"""Flask CLI integration: ``vtb flask`` command group and application resolution."""

import code
import contextlib
import copy
import importlib.util
import inspect
import os
import re
import sys
import tomllib
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, cast

import click

from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError, MissingDependencyError, raise_cli_error
from vertebra.cli.inspect_cmd import _extract_routes, _format_routes_text, _format_routes_tree
from vertebra.cli.plugin_registry import VertebraEnv, VertebraGroup, app_options
from vertebra.utils.module_loader import ensure_module, import_module, import_optional, parse_factory_expression
from vertebra.utils.serializers import format_json

__all__ = (
    "FlaskCLIGroup",
    "flask_group",
    "register_flask_cli",
    "resolve_flask_app",
)

_APP_SPLIT_RE = re.compile(r":(?![\\/])")
_AUTODISCOVER_FILES: tuple[str, ...] = ("app.py", "wsgi.py")
_INSTANCE_ATTRS: tuple[str, ...] = ("app", "application")
_FACTORY_ATTRS: tuple[str, ...] = ("create_app", "make_app")


def resolve_flask_app(app_path: str | None = None, *, app_dir: Path | None = None) -> tuple[Any, str]:
    """Resolve a Flask application instance or factory and ensure ``VertebraPlugin`` attachment.

    Resolution order:
        1. Explicit ``app_path`` argument
        2. ``FLASK_APP`` environment variable
        3. ``VERTEBRA_APP`` environment variable
        4. ``[tool.vertebra].app`` or ``[tool.flask].app`` in ``pyproject.toml``
        5. Flask autodiscovery (``app.py``, ``wsgi.py``)

    Args:
        app_path: Optional ``module:attr`` or ``module:factory()`` specification.
        app_dir: Optional directory added to ``sys.path`` for discovery.

    Returns:
        Tuple of ``(flask_app, resolved_import_path)``.
    """
    flask_mod, flask_cli_mod, base_dir, raw_target = _prepare_flask_target_discovery(
        app_path=app_path,
        app_dir=app_dir,
    )
    parts = _APP_SPLIT_RE.split(raw_target, maxsplit=1)
    module_target = parts[0].strip()
    attr_expr = parts[1].strip() if len(parts) > 1 and parts[1].strip() else None
    module = _load_target_module(module_target, base_dir, flask_cli_mod)
    app_obj, resolved_label = _resolve_from_module(module, attr_expr, flask_mod, raw_target=raw_target)
    _ensure_flask_extension_integration(app_obj)
    return app_obj, resolved_label


class FlaskCLIGroup(VertebraGroup):
    """Click command group merging Vertebra Flask subcommands with ``app.cli`` commands."""

    def list_commands(self, ctx: click.Context) -> list[str]:
        """List built-in Flask subcommands together with any discovered ``app.cli`` commands."""
        names = set(super().list_commands(ctx))
        resolved = _resolve_context_flask_app(ctx, silent=True)
        if resolved is not None:
            flask_app, _ = resolved
            names.update(_collect_app_cli_commands(flask_app).keys())
        return sorted(names)

    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        """Resolve a built-in command or a custom Flask ``app.cli`` / ``Blueprint`` command."""
        builtin = super().get_command(ctx, cmd_name)
        if builtin is not None:
            return builtin

        resolved = _resolve_context_flask_app(ctx, silent=False)
        if resolved is None:
            return None
        flask_app, _ = resolved
        app_commands = _collect_app_cli_commands(flask_app)
        target = app_commands.get(cmd_name)
        if target is None:
            return None
        return _wrap_flask_command(target, flask_app)


@click.group(
    cls=FlaskCLIGroup,
    name="flask",
    help="Manage, inspect, and run Flask applications with Vertebra.",
    no_args_is_help=True,
)
@click.option(
    "--app",
    "app_path",
    default=None,
    expose_value=False,
    is_eager=True,
    callback=lambda ctx, param, value: _store_flask_app_path(ctx, param, value),
    help="Flask application import path in MODULE:ATTR format.",
)
@click.option(
    "--app-dir",
    "app_dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
    default=None,
    expose_value=False,
    is_eager=True,
    callback=lambda ctx, param, value: _store_flask_app_dir(ctx, param, value),
    help="Directory added to sys.path for Flask application discovery.",
)
def flask_group() -> None:
    """Manage, inspect, and run Flask applications with Vertebra."""


@flask_group.command("routes")
@app_options
@click.option("--method", default=None, help="Filter routes by HTTP/WebSocket method (case-insensitive).")
@click.option(
    "--format",
    "output_format",
    type=click.Choice(("table", "tree", "json"), case_sensitive=False),
    default=None,
    help="Output format: table, tree, or json (defaults to table).",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Alias for --format json.")
def flask_routes(
    method: str | None = None,
    output_format: str | None = None,
    as_json: bool = False,
) -> None:
    """List URL routes registered on the resolved Flask application."""
    normalized_format = output_format.lower() if output_format is not None else None
    if as_json and normalized_format is not None and normalized_format != "json":
        raise CLIError(
            "Cannot combine --json with --format other than 'json'.",
            hint="Use --format json or omit --json.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    effective_format = "json" if as_json else (normalized_format or "table")

    ctx = click.get_current_context()
    resolved = _resolve_context_flask_app(ctx, silent=False)
    if resolved is None:
        raise CLIError("Could not resolve Flask application.", exit_code=EXIT_CONFIG_ERROR)
    flask_app, _ = resolved

    entries = _extract_routes(flask_app)
    if method is not None:
        method_target = method.strip().upper()
        entries = [entry for entry in entries if entry.method.upper() == method_target]

    entries.sort(key=lambda entry: (entry.path, entry.method, entry.name))

    if effective_format == "json":
        click.echo(format_json(entries))
        return
    if not entries:
        click.echo("No routes matched.")
        return
    if effective_format == "tree":
        click.echo(_format_routes_tree(entries))
        return
    click.echo(_format_routes_text(entries))


@flask_group.command("shell")
@app_options
def flask_shell() -> None:
    """Start an interactive Python shell inside the Flask application context."""
    ctx = click.get_current_context()
    resolved = _resolve_context_flask_app(ctx, silent=False)
    if resolved is None:
        raise CLIError("Could not resolve Flask application.", exit_code=EXIT_CONFIG_ERROR)
    flask_app, resolved_path = resolved

    with flask_app.app_context():
        make_shell_ctx = getattr(flask_app, "make_shell_context", None)
        raw_locals = make_shell_ctx() if callable(make_shell_ctx) else None
        shell_locals: dict[str, Any] = (
            {str(key): value for key, value in raw_locals.items()}
            if isinstance(raw_locals, Mapping)
            else {"app": flask_app}
        )
        banner = f"Python {sys.version} on {sys.platform}\nApp: {resolved_path} ({flask_app.import_name})"
        code.interact(banner=banner, local=shell_locals)


@flask_group.command(
    "run",
    context_settings={"ignore_unknown_options": True, "allow_extra_args": True},
)
@click.argument("app", required=False, default=None)
@app_options
@click.option("-H", "--host", default="127.0.0.1", show_default=True, help="Host to bind to.")
@click.option("-p", "--port", type=int, default=8000, show_default=True, help="Port to bind to.")
@click.option("-W", "--workers", type=int, default=None, help="Number of worker processes.")
@click.option("--no-banner", is_flag=True, default=False, help="Disable startup banner.")
def flask_run(
    app: str | None = None,
    host: str = "127.0.0.1",
    port: int = 8000,
    workers: int | None = None,
    no_banner: bool = False,
) -> None:
    """Run the resolved Flask application on the Vertebra server."""
    ctx = click.get_current_context()
    app_opt, app_dir_opt, _ = _resolve_app_options_from_context(ctx)
    explicit_target = app or app_opt
    try:
        resolved_path = _resolve_flask_target_label(app_path=explicit_target, app_dir=app_dir_opt)
    except MissingDependencyError as exc:
        raise_cli_error(exc)

    forwarded_args: list[str] = [resolved_path, "--host", host, "--port", str(port)]
    if workers is not None:
        forwarded_args.extend(["--workers", str(workers)])
    if no_banner:
        forwarded_args.append("--no-banner")
    forwarded_args.extend(ctx.args)

    run_mod = ensure_module("vertebra.cli.run")
    if app_dir_opt is not None:
        resolved_dir = str(app_dir_opt.resolve())
        if resolved_dir not in sys.path:
            sys.path.insert(0, resolved_dir)
        prev_pythonpath = os.environ.get("PYTHONPATH")
        existing_entries = [entry for entry in (prev_pythonpath or "").split(os.pathsep) if entry]
        if resolved_dir not in existing_entries:
            os.environ["PYTHONPATH"] = os.pathsep.join([resolved_dir, *existing_entries])
        try:
            run_mod.run.main(args=forwarded_args, prog_name="vtb flask run", standalone_mode=False)
        finally:
            if prev_pythonpath is None:
                os.environ.pop("PYTHONPATH", None)
            else:
                os.environ["PYTHONPATH"] = prev_pythonpath
        return
    run_mod.run.main(args=forwarded_args, prog_name="vtb flask run", standalone_mode=False)


def register_flask_cli(cli_group: click.Group) -> None:
    """Mount ``flask_group`` on ``cli_group`` under the ``flask`` command name."""
    if "flask" not in cli_group.commands:
        cli_group.add_command(flask_group, name="flask")


def _read_flask_pyproject_app(project_dir: Path) -> str | None:
    """Read an application import path from ``[tool.vertebra]`` or ``[tool.flask]`` in ``pyproject.toml``."""
    pyproject_path = project_dir / "pyproject.toml"
    if not pyproject_path.is_file():
        return None
    with contextlib.suppress(OSError, tomllib.TOMLDecodeError):
        data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
        tool = data.get("tool")
        if isinstance(tool, Mapping):
            for section_key in ("vertebra", "flask", "vtb"):
                section = tool.get(section_key)
                if isinstance(section, Mapping):
                    app_val = section.get("app")
                    if isinstance(app_val, str) and app_val.strip():
                        return app_val.strip()
    return None


def _autodiscover_flask_target(project_dir: Path) -> str | None:
    """Return the first existing Flask entrypoint filename (``app.py`` or ``wsgi.py``) in ``project_dir``."""
    for filename in _AUTODISCOVER_FILES:
        if (project_dir / filename).is_file():
            return filename
    return None


def _is_flask_app_instance(candidate: Any, flask_mod: Any) -> bool:
    """Return True when ``candidate`` is a ``Flask`` instance or duck-typed Flask WSGI application."""
    flask_cls = getattr(flask_mod, "Flask", None)
    if isinstance(flask_cls, type) and isinstance(candidate, flask_cls):
        return True
    return (
        candidate is not None
        and not isinstance(candidate, type)
        and hasattr(candidate, "url_map")
        and hasattr(candidate, "view_functions")
    )


def _load_module_from_file(file_path: Path, flask_cli_mod: Any) -> Any:
    """Load a Python module from ``file_path``, avoiding stale ``sys.modules`` cache collisions."""
    resolved_file = file_path.resolve()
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
                f"Could not load Flask module from {resolved_file}.",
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
    try:
        return import_module(module_name)
    except ImportError as exc:
        raise CLIError(
            f"Could not import Flask module {module_name!r} from {resolved_file}: {exc}",
            exit_code=EXIT_CONFIG_ERROR,
        ) from exc


def _load_target_module(target: str, base_dir: Path, flask_cli_mod: Any) -> Any:
    """Load a Flask module by dotted import path or filesystem ``.py`` path."""
    cleaned = target.strip()
    candidate_file = Path(cleaned)
    if not candidate_file.is_absolute():
        candidate_file = base_dir / candidate_file
    if (cleaned.endswith(".py") or "/" in cleaned or "\\" in cleaned) and candidate_file.is_file():
        return _load_module_from_file(candidate_file, flask_cli_mod)
    if (base_dir / f"{cleaned}.py").is_file() and "." not in cleaned and cleaned not in sys.modules:
        return _load_module_from_file(base_dir / f"{cleaned}.py", flask_cli_mod)
    try:
        return import_module(cleaned)
    except ImportError as exc:
        raise CLIError(
            f"Could not import Flask application module {cleaned!r}: {exc}",
            hint="Verify --app / FLASK_APP and --app-dir or PYTHONPATH.",
            exit_code=EXIT_CONFIG_ERROR,
        ) from exc


def _parse_flask_attr_expression(
    cleaned_expr: str, *, raw_target: str
) -> tuple[str, bool, tuple[Any, ...], dict[str, Any]]:
    try:
        return parse_factory_expression(cleaned_expr)
    except ValueError as exc:
        raise CLIError(
            f"Unsupported Flask application reference {cleaned_expr!r} in {raw_target!r}: {exc}",
            exit_code=EXIT_CONFIG_ERROR,
        ) from exc


def _prepare_flask_target_discovery(
    *,
    app_path: str | None = None,
    app_dir: Path | None = None,
) -> tuple[Any, Any, Path, str]:
    flask_mod = ensure_module("flask", package="flask", install_package="flask")
    flask_cli_mod = ensure_module("flask.cli", package="flask", install_package="flask")

    base_dir = (app_dir or Path.cwd()).resolve()
    base_dir_str = str(base_dir)
    if base_dir_str not in sys.path:
        sys.path.insert(0, base_dir_str)

    raw_target = app_path.strip() if app_path and app_path.strip() else None
    if raw_target is None:
        for env_key in ("FLASK_APP", "VERTEBRA_APP"):
            env_val = os.environ.get(env_key, "").strip()
            if env_val:
                raw_target = env_val
                break
    if raw_target is None:
        raw_target = _read_flask_pyproject_app(base_dir)
    if raw_target is None:
        raw_target = _autodiscover_flask_target(base_dir)
    if raw_target is None:
        raise CLIError(
            "Could not resolve Flask application.",
            hint="Pass --app MODULE:ATTR, set FLASK_APP or VERTEBRA_APP, configure [tool.flask].app, or provide app.py / wsgi.py.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    return flask_mod, flask_cli_mod, base_dir, raw_target


def _resolve_flask_target_label(app_path: str | None = None, *, app_dir: Path | None = None) -> str:
    """Validate and normalize a Flask target string without eagerly invoking factory callables."""
    flask_mod, flask_cli_mod, base_dir, raw_target = _prepare_flask_target_discovery(
        app_path=app_path,
        app_dir=app_dir,
    )
    parts = _APP_SPLIT_RE.split(raw_target, maxsplit=1)
    module_target = parts[0].strip()
    attr_expr = parts[1].strip() if len(parts) > 1 and parts[1].strip() else None

    if attr_expr is not None:
        attr_name, is_explicit_call, _args, _kwargs = _parse_flask_attr_expression(
            attr_expr,
            raw_target=raw_target,
        )
        is_file_ref = (
            module_target.endswith(".py")
            or "/" in module_target
            or "\\" in module_target
            or (base_dir / f"{module_target}.py").is_file()
        )
        existing_mod = sys.modules.get(module_target)
        if existing_mod is not None:
            if not hasattr(existing_mod, attr_name):
                raise CLIError(
                    f"Module {module_target!r} has no attribute {attr_name!r}.",
                    exit_code=EXIT_CONFIG_ERROR,
                )
            target = getattr(existing_mod, attr_name)
            if is_explicit_call and not callable(target):
                raise CLIError(
                    f"Target {f'{module_target}:{attr_expr}'!r} did not resolve to a callable Flask factory.",
                    exit_code=EXIT_CONFIG_ERROR,
                )
            return f"{module_target}:{attr_expr}"
        if not is_file_ref:
            try:
                spec = importlib.util.find_spec(module_target)
            except (ImportError, ModuleNotFoundError, ValueError) as exc:
                raise CLIError(
                    f"Could not locate Flask application module {module_target!r}: {exc}",
                    hint="Verify --app / FLASK_APP and --app-dir or PYTHONPATH.",
                    exit_code=EXIT_CONFIG_ERROR,
                ) from exc
            if spec is None:
                raise CLIError(
                    f"Could not locate Flask application module {module_target!r}.",
                    hint="Verify --app / FLASK_APP and --app-dir or PYTHONPATH.",
                    exit_code=EXIT_CONFIG_ERROR,
                )
            return f"{module_target}:{attr_expr}"

    module = _load_target_module(module_target, base_dir, flask_cli_mod)
    mod_name = str(getattr(module, "__name__", raw_target))
    if attr_expr is not None:
        attr_name, is_explicit_call, _args, _kwargs = _parse_flask_attr_expression(
            attr_expr,
            raw_target=raw_target,
        )
        if not hasattr(module, attr_name):
            raise CLIError(
                f"Module {mod_name!r} has no attribute {attr_name!r}.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        target = getattr(module, attr_name)
        if is_explicit_call and not callable(target):
            raise CLIError(
                f"Target {f'{mod_name}:{attr_expr}'!r} did not resolve to a callable Flask factory.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        return f"{mod_name}:{attr_expr}"

    for attr_name in _INSTANCE_ATTRS:
        if _is_flask_app_instance(getattr(module, attr_name, None), flask_mod):
            return f"{mod_name}:{attr_name}"
    matches = [
        key for key, val in vars(module).items() if not key.startswith("_") and _is_flask_app_instance(val, flask_mod)
    ]
    if len(matches) == 1:
        return f"{mod_name}:{matches[0]}"
    if len(matches) > 1:
        raise CLIError(
            f"Detected multiple Flask applications in module {mod_name!r}.",
            hint=f"Specify the attribute explicitly using '{mod_name}:NAME'.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    for attr_name in _FACTORY_ATTRS:
        factory = getattr(module, attr_name, None)
        if callable(factory) and not isinstance(factory, type):
            return f"{mod_name}:{attr_name}"
    raise CLIError(
        f"Failed to find a Flask application or factory in module {mod_name!r}.",
        hint=f"Specify '{mod_name}:app' or '{mod_name}:create_app'.",
        exit_code=EXIT_CONFIG_ERROR,
    )


def _invoke_flask_factory(
    factory: Callable[..., Any],
    flask_mod: Any,
    *,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
    target_label: str,
) -> Any:
    """Invoke a Flask application factory, supporting zero-arg, defaulted, and ``ScriptInfo`` signatures."""
    call_kwargs = kwargs or {}
    if args or call_kwargs:
        try:
            return factory(*args, **call_kwargs)
        except TypeError as exc:
            raise CLIError(
                f"Failed to invoke Flask factory {target_label!r}: {exc}",
                exit_code=EXIT_CONFIG_ERROR,
            ) from exc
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
                flask_cli = getattr(flask_mod, "cli", None)
                script_info_cls = getattr(flask_cli, "ScriptInfo", None)
                if callable(script_info_cls):
                    return factory(script_info_cls(app_import_path=target_label))
        raise CLIError(
            f"Failed to invoke Flask factory {target_label!r}: {zero_arg_exc}",
            hint=f"Pass explicit arguments such as {target_label}(...) if the factory requires parameters.",
            exit_code=EXIT_CONFIG_ERROR,
        ) from zero_arg_exc


def _resolve_from_module(
    module: Any,
    attr_expr: str | None,
    flask_mod: Any,
    *,
    raw_target: str,
) -> tuple[Any, str]:
    """Resolve a Flask app instance or factory from an imported ``module``."""
    mod_name = str(getattr(module, "__name__", raw_target))
    if attr_expr is None:
        for attr_name in _INSTANCE_ATTRS:
            candidate = getattr(module, attr_name, None)
            if _is_flask_app_instance(candidate, flask_mod):
                return candidate, f"{mod_name}:{attr_name}"

        matches = [
            (key, val)
            for key, val in vars(module).items()
            if not key.startswith("_") and _is_flask_app_instance(val, flask_mod)
        ]
        if len(matches) == 1:
            attr_name, app_obj = matches[0]
            return app_obj, f"{mod_name}:{attr_name}"
        if len(matches) > 1:
            raise CLIError(
                f"Detected multiple Flask applications in module {mod_name!r}.",
                hint=f"Specify the attribute explicitly using '{mod_name}:NAME'.",
                exit_code=EXIT_CONFIG_ERROR,
            )

        for attr_name in _FACTORY_ATTRS:
            factory = getattr(module, attr_name, None)
            if callable(factory) and not isinstance(factory, type):
                label = f"{mod_name}:{attr_name}"
                app_obj = _invoke_flask_factory(factory, flask_mod, target_label=label)
                if _is_flask_app_instance(app_obj, flask_mod):
                    return app_obj, label

        raise CLIError(
            f"Failed to find a Flask application or factory in module {mod_name!r}.",
            hint=f"Specify '{mod_name}:app' or '{mod_name}:create_app'.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    cleaned_expr = attr_expr.strip()
    attr_name, is_explicit_call, call_args, call_kwargs = _parse_flask_attr_expression(
        cleaned_expr,
        raw_target=raw_target,
    )

    if not hasattr(module, attr_name):
        raise CLIError(
            f"Module {mod_name!r} has no attribute {attr_name!r}.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    target = getattr(module, attr_name)
    resolved_label = f"{mod_name}:{cleaned_expr}"
    if _is_flask_app_instance(target, flask_mod) and not is_explicit_call:
        return target, resolved_label
    if callable(target) and not isinstance(target, type):
        app_obj = _invoke_flask_factory(
            target,
            flask_mod,
            args=call_args,
            kwargs=call_kwargs,
            target_label=resolved_label,
        )
        if _is_flask_app_instance(app_obj, flask_mod):
            return app_obj, resolved_label

    raise CLIError(
        f"Target {resolved_label!r} did not resolve to a Flask application.",
        exit_code=EXIT_CONFIG_ERROR,
    )


def _ensure_flask_extension_integration(app: Any) -> None:
    """Lazily attach ``VertebraPlugin`` to ``app`` via ``vertebra.extensions.flask`` when available."""
    flask_ext = import_optional("vertebra.extensions.flask")
    if flask_ext is None:
        return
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
        (state_cls is not None and isinstance(existing_state, state_cls))
        or (plugin_cls is not None and isinstance(existing_state, plugin_cls))
        or (plugin_cls is not None and isinstance(existing_plugin, plugin_cls))
    )
    if not already_attached and isinstance(plugin_cls, type):
        plugin_cls(app)


def _collect_app_cli_commands(app: Any) -> dict[str, click.Command]:
    """Collect custom ``app.cli.commands`` and registered ``Blueprint`` CLI commands from ``app``."""
    commands: dict[str, click.Command] = {}
    cli_group = getattr(app, "cli", None)
    raw_commands = getattr(cli_group, "commands", None)
    if isinstance(raw_commands, Mapping):
        for name, cmd in raw_commands.items():
            if isinstance(name, str) and isinstance(cmd, click.Command):
                commands[name] = cmd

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
    """Return a shallow copy of ``cmd`` whose ``invoke`` enters ``app.app_context()``."""
    wrapped = copy.copy(cmd)
    cmd_type = type(cmd)

    def _invoke_with_app_context(ctx: click.Context) -> Any:
        with app.app_context():
            return cmd_type.invoke(wrapped, ctx)

    object.__setattr__(wrapped, "invoke", _invoke_with_app_context)
    return wrapped


def _resolve_app_options_from_context(ctx: click.Context) -> tuple[str | None, Path | None, VertebraEnv | None]:
    """Extract ``app_path``, ``app_dir``, and any compatible ``VertebraEnv`` across the Click context chain."""
    app_path: str | None = None
    app_dir: Path | None = None
    env_candidate: VertebraEnv | None = None

    chain: list[click.Context] = []
    cursor: click.Context | None = ctx
    while cursor is not None:
        chain.append(cursor)
        cursor = cursor.parent

    for node in chain:
        if app_path is None:
            raw_cmd_path = node.meta.get("_vertebra_cmd_app_path") or node.meta.get("_vertebra_flask_app_path")
            if isinstance(raw_cmd_path, str) and raw_cmd_path.strip():
                app_path = raw_cmd_path.strip()
        if app_dir is None:
            raw_cmd_dir = node.meta.get("_vertebra_cmd_app_dir") or node.meta.get("_vertebra_flask_app_dir")
            if isinstance(raw_cmd_dir, Path):
                app_dir = raw_cmd_dir
        if app_path is None:
            param_path = node.params.get("app_path")
            if isinstance(param_path, str) and param_path.strip():
                app_path = param_path.strip()
        if app_dir is None:
            param_dir = node.params.get("app_dir")
            if isinstance(param_dir, Path):
                app_dir = param_dir
        if env_candidate is None and isinstance(node.obj, VertebraEnv):
            env_candidate = node.obj

    return app_path, app_dir, env_candidate


def _resolve_context_flask_app(
    ctx: click.Context,
    *,
    silent: bool = False,
) -> tuple[Any, str] | None:
    """Resolve and cache ``(flask_app, app_path)`` on the active ``flask`` Click context."""
    cache_ctx = ctx
    cursor: click.Context | None = ctx
    while cursor is not None:
        if isinstance(cursor.command, FlaskCLIGroup):
            cache_ctx = cursor
            break
        cursor = cursor.parent

    app_path, app_dir, env_candidate = _resolve_app_options_from_context(ctx)
    has_override = bool(
        ctx.meta.get("_vertebra_cmd_app_path") is not None or ctx.meta.get("_vertebra_cmd_app_dir") is not None
    )
    if not has_override:
        cached = cache_ctx.meta.get("_vertebra_flask_app")
        if isinstance(cached, tuple) and len(cached) == 2:
            return cast("tuple[Any, str]", cached)

    if (
        env_candidate is not None
        and not has_override
        and (app_path is None or app_path == env_candidate.app_path)
        and hasattr(env_candidate.app, "url_map")
        and hasattr(env_candidate.app, "view_functions")
    ):
        _ensure_flask_extension_integration(env_candidate.app)
        result = (env_candidate.app, env_candidate.app_path)
        cache_ctx.meta["_vertebra_flask_app"] = result
        return result

    try:
        resolved = resolve_flask_app(app_path=app_path, app_dir=app_dir)
    except MissingDependencyError as exc:
        if silent:
            return None
        raise_cli_error(exc)
    except CLIError:
        if silent:
            return None
        raise

    if not has_override:
        cache_ctx.meta["_vertebra_flask_app"] = resolved
    return resolved


def _store_flask_app_path(ctx: click.Context, _param: click.Parameter, value: str | None) -> None:
    if value is not None and value.strip():
        ctx.meta["_vertebra_flask_app_path"] = value.strip()
        ctx.meta.pop("_vertebra_flask_app", None)


def _store_flask_app_dir(ctx: click.Context, _param: click.Parameter, value: Path | None) -> None:
    if value is not None:
        ctx.meta["_vertebra_flask_app_dir"] = value
        ctx.meta.pop("_vertebra_flask_app", None)
