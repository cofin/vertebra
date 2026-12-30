"""Application inspection and shell CLI commands: ``vtb info``, ``vtb routes``, ``vtb schema``, and ``vtb shell``."""

import code
import platform
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import click
import msgspec

import vertebra
from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError
from vertebra.cli.launch import write_text_atomic
from vertebra.cli.plugin_registry import app_options
from vertebra.framework.app import Vertebra
from vertebra.framework.plugins import (
    CLIPluginProtocol,
    DIPlugin,
    InitPluginProtocol,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.framework.routing.router import Route
from vertebra.framework.security.policy import RUNTIME_PLAN_OPT_KEY, SecurityRuntimePlan
from vertebra.framework.security.principal import AuthorizationPredicate
from vertebra.utils.module_loader import import_module, import_optional
from vertebra.utils.serializers import encode_json, format_json

if TYPE_CHECKING:
    import contextlib

    from vertebra.cli.plugin_registry import VertebraEnv

__all__ = ("info", "routes", "schema", "shell")

_PLUGIN_PROTOCOL_TAGS: tuple[tuple[str, type[Any]], ...] = (
    ("init", InitPluginProtocol),
    ("cli", CLIPluginProtocol),
    ("receive_route", ReceiveRoutePlugin),
    ("serialization", SerializationPlugin),
    ("di", DIPlugin),
    ("openapi", OpenAPISchemaPlugin),
)


@click.command("info")
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit application information as JSON.")
def info(env: "VertebraEnv", as_json: bool = False) -> None:
    """Display application metadata, route and mount counts, and registered plugins."""
    payload = _build_app_info(env)
    if as_json:
        click.echo(format_json(payload))
        return
    click.echo(_format_info_text(payload))


@click.command("routes")
@app_options
@click.option("--method", default=None, help="Filter routes by HTTP/WebSocket method (case-insensitive).")
@click.option("--tag", default=None, help="Filter routes by tag (case-insensitive).")
@click.option(
    "--security",
    "show_security",
    is_flag=True,
    default=False,
    help="Display compiled authentication, CSRF, and guard security posture per route.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(("table", "tree", "json"), case_sensitive=False),
    default=None,
    help="Output format: table, tree, or json (defaults to table).",
)
@click.option("--json", "as_json", is_flag=True, default=False, help="Alias for --format json.")
def routes(
    env: "VertebraEnv",
    method: str | None = None,
    tag: str | None = None,
    show_security: bool = False,
    output_format: str | None = None,
    as_json: bool = False,
) -> None:
    """List application routes or compiled security posture sorted by path, method, and name."""
    normalized_format = output_format.lower() if output_format is not None else None
    if as_json and normalized_format is not None and normalized_format != "json":
        raise CLIError(
            "Cannot combine --json with --format other than 'json'.",
            hint="Use --format json or omit --json.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    effective_format = "json" if as_json else (normalized_format or "table")

    if show_security:
        if effective_format == "tree":
            raise CLIError(
                "Cannot combine --security with --format tree.",
                hint="Use --format table or --format json.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        mechanism_transports = _resolve_mechanism_transports(env.app)
        report = _build_security_routes_report(
            env.app,
            mechanism_transports=mechanism_transports,
            method_filter=method,
            tag_filter=tag,
        )
        if effective_format == "json":
            click.echo(format_json(report))
            return
        click.echo(_format_security_report_text(report, mechanism_transports=mechanism_transports))
        return

    entries = _extract_routes(env.app)
    if method is not None:
        method_target = method.strip().upper()
        entries = [entry for entry in entries if entry.method.upper() == method_target]
    if tag is not None:
        tag_target = tag.strip().lower()
        entries = [entry for entry in entries if any(t.lower() == tag_target for t in entry.tags)]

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


@click.command("schema")
@app_options
@click.option(
    "--type",
    "schema_type",
    type=click.Choice(("openapi", "asyncapi", "mcp"), case_sensitive=False),
    default="openapi",
    show_default=True,
    help="Specification type to emit.",
)
@click.option(
    "--format",
    "output_format",
    type=click.Choice(("json", "yaml"), case_sensitive=False),
    default="json",
    show_default=True,
    help="Serialization format for the emitted specification.",
)
@click.option(
    "--compact",
    is_flag=True,
    default=False,
    help="Emit compact single-line JSON output (requires --format json).",
)
@click.option(
    "--strict-bounds",
    is_flag=True,
    default=False,
    help="Fail when any MCP tool or nested JSON Schema description exceeds character limits (--type mcp only).",
)
@click.option(
    "--max-spec-bytes",
    "max_spec_bytes",
    type=int,
    default=None,
    help="Fail when the rendered UTF-8 MCP specification exceeds this byte limit (--type mcp only).",
)
@click.option(
    "--output",
    "output",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Write the rendered specification to a UTF-8 file instead of stdout.",
)
def schema(
    env: "VertebraEnv",
    schema_type: str = "openapi",
    output_format: str = "json",
    compact: bool = False,
    strict_bounds: bool = False,
    max_spec_bytes: int | None = None,
    output: Path | None = None,
) -> None:
    """Export the application OpenAPI, AsyncAPI, or MCP tool specification."""
    normalized_type = schema_type.lower()
    normalized_format = output_format.lower()
    if strict_bounds and normalized_type != "mcp":
        raise CLIError(
            "--strict-bounds is only supported with --type mcp.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    if max_spec_bytes is not None and normalized_type != "mcp":
        raise CLIError(
            "--max-spec-bytes is only supported with --type mcp.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    if max_spec_bytes is not None and max_spec_bytes <= 0:
        raise CLIError(
            "--max-spec-bytes must be a positive integer.",
            exit_code=EXIT_CONFIG_ERROR,
        )
    if compact and normalized_format != "json":
        raise CLIError(
            "--compact requires --format json.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if normalized_type == "openapi":
        doc = _build_openapi_document(env.app)
    elif normalized_type == "asyncapi":
        doc = _build_asyncapi_document(env.app)
    elif normalized_type == "mcp":
        tools = import_module("vertebra.cli.ai._helpers").collect_mcp_tools(env.app, env.app_path)
        if strict_bounds:
            validate_tool_descriptions = import_module("vertebra.agent.core.schema").validate_tool_descriptions
            violations = validate_tool_descriptions(tools)
            if violations:
                msg = "Tool description bounds exceeded:\n" + "\n".join(f"- {item}" for item in violations)
                raise click.ClickException(msg)
        doc = {"tools": tools}
    else:
        raise CLIError(
            f"Unsupported schema type {schema_type!r}.",
            hint="Use --type openapi, --type asyncapi, or --type mcp.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if normalized_format == "json":
        rendered = encode_json(doc) if compact else format_json(doc)
    elif normalized_format == "yaml":
        yaml_mod = import_optional("yaml")
        if yaml_mod is None:
            raise CLIError(
                "YAML export requires PyYAML.",
                hint="Install it with: uv add pyyaml (or use --format json).",
                exit_code=EXIT_CONFIG_ERROR,
            )
        rendered = str(yaml_mod.safe_dump(doc, sort_keys=False))
    else:
        raise CLIError(
            f"Unsupported output format {output_format!r}.",
            hint="Use --format json or --format yaml.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if max_spec_bytes is not None:
        rendered_bytes = len(rendered.encode("utf-8"))
        if rendered_bytes > max_spec_bytes:
            msg = (
                f"Rendered MCP specification is {rendered_bytes} bytes, "
                f"exceeding --max-spec-bytes limit of {max_spec_bytes} bytes."
            )
            raise click.ClickException(msg)

    if output is not None:
        write_text_atomic(output, rendered + "\n")
        return
    click.echo(rendered)


@click.command("shell")
@app_options
def shell(env: "VertebraEnv") -> None:
    """Start an interactive Python shell with the resolved application loaded."""
    app = env.app
    app_context_fn = getattr(app, "app_context", None)
    if callable(app_context_fn):
        with cast("contextlib.AbstractContextManager[Any]", app_context_fn()):
            make_shell_ctx = getattr(app, "make_shell_context", None)
            raw_locals = make_shell_ctx() if callable(make_shell_ctx) else None
            shell_locals: dict[str, Any] = (
                {str(key): value for key, value in raw_locals.items()}
                if isinstance(raw_locals, Mapping)
                else {"app": app, "env": env}
            )
            import_name = getattr(app, "import_name", type(app).__qualname__)
            banner = f"Python {sys.version} on {sys.platform}\nApp: {env.app_path} ({import_name})"
            code.interact(banner=banner, local=shell_locals)
        return

    app_cls = type(app)
    banner = (
        f"Python {sys.version} on {sys.platform}\nApp: {env.app_path} ({app_cls.__module__}.{app_cls.__qualname__})"
    )
    code.interact(banner=banner, local={"app": app, "env": env})


class _PluginSummary(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Plugin name and implemented protocol tags reported by ``vtb info``."""

    name: str
    protocols: tuple[str, ...] = ()


class _AppInfo(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Application metadata payload emitted by ``vtb info``."""

    app_path: str
    app_type: str
    vertebra_version: str
    python_version: str
    debug: bool
    route_count: int
    mount_count: int
    plugins: tuple[_PluginSummary, ...] = ()


class _RouteSummary(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Normalized route descriptor emitted by ``vtb routes``."""

    method: str
    path: str
    handler: str
    name: str = ""
    route_type: str = msgspec.field(default="http", name="type")
    tags: tuple[str, ...] = ()


class _RouteTreeNode(msgspec.Struct):
    """Internal prefix-tree node grouping routes by URL path segment."""

    routes: list[_RouteSummary] = msgspec.field(default_factory=list)
    children: dict[str, "_RouteTreeNode"] = msgspec.field(default_factory=dict)


class _SecurityRouteEntry(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Compiled security posture summary for a single HTTP route."""

    path: str
    method: str
    policy: str
    auth: bool
    auth_modes: tuple[str, ...] = ()
    transports: tuple[str, ...] = ()
    csrf: str
    guards: tuple[str, ...] = ()
    excluded_with_guards: bool = False


class _SecurityRoutesReport(msgspec.Struct, frozen=True, gc=False, kw_only=True):
    """Aggregate security route report emitted by ``vtb routes --security``."""

    routes: tuple[_SecurityRouteEntry, ...] = ()
    total: int = 0
    excluded: int = 0
    excluded_with_guards: int = 0


def _iter_app_plugins(app: Any) -> list[Any]:
    """Return deduplicated plugin instances attached to ``app``."""
    collected: list[Any] = []
    seen_ids: set[int] = set()

    def _append_unique(entry: Any) -> None:
        if entry is None:
            return
        entry_id = id(entry)
        if entry_id not in seen_ids:
            seen_ids.add(entry_id)
            collected.append(entry)

    plugins_attr = getattr(app, "plugins", None)
    if plugins_attr is not None:
        if isinstance(plugins_attr, PluginRegistry):
            for entry in plugins_attr.plugins:
                _append_unique(entry)
        else:
            inner = getattr(plugins_attr, "plugins", None)
            if isinstance(inner, Sequence) and not isinstance(inner, (str, bytes)):
                for entry in inner:
                    _append_unique(entry)
            elif isinstance(plugins_attr, Sequence) and not isinstance(plugins_attr, (str, bytes)):
                for entry in plugins_attr:
                    _append_unique(entry)
            else:
                for bucket_name in ("init", "cli", "receive_route", "serialization", "di", "openapi"):
                    bucket = getattr(plugins_attr, bucket_name, None)
                    if isinstance(bucket, Iterable) and not isinstance(bucket, (str, bytes, Mapping)):
                        for entry in bucket:
                            _append_unique(entry)
                if (
                    not collected
                    and isinstance(plugins_attr, Iterable)
                    and not isinstance(plugins_attr, (str, bytes, Mapping))
                ):
                    for entry in plugins_attr:
                        _append_unique(entry)

    extensions_attr = getattr(app, "extensions", None)
    if isinstance(extensions_attr, Mapping):
        vertebra_state = extensions_attr.get("vertebra")
        if vertebra_state is not None:
            _append_unique(getattr(vertebra_state, "plugin", vertebra_state))

    return collected


def _plugin_protocols(plugin: Any) -> tuple[str, ...]:
    """Return the Vertebra plugin protocol tags satisfied by ``plugin``."""
    return tuple(tag for tag, protocol in _PLUGIN_PROTOCOL_TAGS if isinstance(plugin, protocol))


def _format_handler_name(handler: Any) -> str:
    """Return a readable handler identifier for route listings."""
    if handler is None:
        return ""
    if isinstance(handler, str):
        return handler
    qualname = getattr(handler, "__qualname__", None)
    if isinstance(qualname, str) and qualname:
        return qualname
    name = getattr(handler, "__name__", None)
    if isinstance(name, str) and name:
        return name
    return repr(handler)


def _normalize_tags(raw_tags: Any) -> tuple[str, ...]:
    """Normalize route tag metadata into a tuple of strings."""
    if raw_tags is None:
        return ()
    if isinstance(raw_tags, str):
        return (raw_tags,)
    if isinstance(raw_tags, Iterable):
        return tuple(str(tag) for tag in raw_tags)
    return ()


def _join_paths(prefix: str, path: str) -> str:
    """Combine a mount prefix and child route path without duplicate slashes."""
    if not prefix:
        return path or "/"
    clean_prefix = prefix.rstrip("/")
    clean_path = path if path.startswith("/") else f"/{path}"
    if clean_path == "/":
        return clean_prefix or "/"
    return f"{clean_prefix}{clean_path}"


def _route_type_for(method: str, route: Any = None, scope_type: str = "") -> str:
    """Return the normalized route kind (``http``, ``websocket``, or ``asgi``)."""
    upper_method = method.upper()
    if (
        upper_method in {"WS", "WEBSOCKET"}
        or "WEBSOCKET" in scope_type.upper()
        or (route is not None and "websocket" in type(route).__name__.lower())
    ):
        return "websocket"
    if upper_method == "ASGI":
        return "asgi"
    return "http"


def _extract_route_name(*targets: Any) -> str:
    """Return the first non-empty string ``name`` attribute across ``targets``."""
    for target in targets:
        raw_name = getattr(target, "name", None)
        if isinstance(raw_name, str) and raw_name:
            return raw_name
    return ""


def _extract_routes_from_iterable(raw_routes: Iterable[Any], *, prefix: str = "") -> list[_RouteSummary]:
    """Normalize routes from native ``Vertebra`` or host framework route collections."""
    summaries: list[_RouteSummary] = []
    for route in raw_routes:
        if isinstance(route, Route):
            summaries.append(
                _RouteSummary(
                    method=route.method.upper(),
                    path=_join_paths(prefix, route.path),
                    handler=_format_handler_name(route.handler),
                    name=route.name or "",
                    route_type=_route_type_for(route.method, route),
                    tags=tuple(str(tag) for tag in route.tags),
                )
            )
            continue

        raw_path = getattr(route, "path", None)
        if not isinstance(raw_path, str):
            continue
        full_path = _join_paths(prefix, raw_path)

        handler_map = getattr(route, "route_handler_map", None)
        if isinstance(handler_map, Mapping):
            for method_key, raw_entry in handler_map.items():
                route_handler = raw_entry[0] if isinstance(raw_entry, tuple) and raw_entry else raw_entry
                handler_target = (
                    getattr(route_handler, "fn", None) or getattr(route_handler, "handler_name", None) or route_handler
                )
                method_name = str(method_key).upper()
                summaries.append(
                    _RouteSummary(
                        method=method_name,
                        path=full_path,
                        handler=_format_handler_name(handler_target),
                        name=_extract_route_name(route_handler, route),
                        route_type=_route_type_for(method_name, route),
                        tags=_normalize_tags(getattr(route_handler, "tags", None)),
                    )
                )
            continue

        single_route_handler = getattr(route, "route_handler", None)
        if single_route_handler is not None:
            scope_type = str(getattr(route, "scope_type", "")).upper()
            method_name = "WS" if "WEBSOCKET" in scope_type or "websocket" in type(route).__name__.lower() else "ASGI"
            handler_target = (
                getattr(single_route_handler, "fn", None)
                or getattr(single_route_handler, "handler_name", None)
                or single_route_handler
            )
            summaries.append(
                _RouteSummary(
                    method=method_name,
                    path=full_path,
                    handler=_format_handler_name(handler_target),
                    name=_extract_route_name(single_route_handler, route),
                    route_type=_route_type_for(method_name, route, scope_type),
                    tags=_normalize_tags(getattr(single_route_handler, "tags", None)),
                )
            )
            continue

        nested_routes = getattr(route, "routes", None)
        if isinstance(nested_routes, Iterable) and not isinstance(nested_routes, (str, bytes)):
            summaries.extend(_extract_routes_from_iterable(nested_routes, prefix=full_path))
            continue

        handler_target = (
            getattr(route, "handler", None) or getattr(route, "endpoint", None) or getattr(route, "name", None)
        )
        route_name = _extract_route_name(route)
        tags = _normalize_tags(getattr(route, "tags", None))
        single_method = getattr(route, "method", None)
        multi_methods = getattr(route, "methods", None)
        if isinstance(single_method, str) and single_method:
            method_name = single_method.upper()
            summaries.append(
                _RouteSummary(
                    method=method_name,
                    path=full_path,
                    handler=_format_handler_name(handler_target),
                    name=route_name,
                    route_type=_route_type_for(method_name, route),
                    tags=tags,
                )
            )
        elif isinstance(multi_methods, Iterable) and not isinstance(multi_methods, (str, bytes)):
            summaries.extend(
                _RouteSummary(
                    method=item,
                    path=full_path,
                    handler=_format_handler_name(handler_target),
                    name=route_name,
                    route_type=_route_type_for(item, route),
                    tags=tags,
                )
                for item in sorted({str(m).upper() for m in multi_methods})
            )
        else:
            fallback_method = "WS" if "websocket" in type(route).__name__.lower() else "ANY"
            summaries.append(
                _RouteSummary(
                    method=fallback_method,
                    path=full_path,
                    handler=_format_handler_name(handler_target),
                    name=route_name,
                    route_type=_route_type_for(fallback_method, route),
                    tags=tags,
                )
            )
    return summaries


def _extract_routes(app: Any) -> list[_RouteSummary]:
    """Extract normalized route summaries from a Vertebra or host framework application."""
    summaries: list[_RouteSummary] = []
    raw_routes = getattr(app, "routes", None)
    if isinstance(raw_routes, Iterable) and not isinstance(raw_routes, (str, bytes)):
        summaries.extend(_extract_routes_from_iterable(raw_routes))

    raw_ws_routes = getattr(app, "websocket_routes", None)
    if isinstance(raw_ws_routes, Iterable) and not isinstance(raw_ws_routes, (str, bytes)):
        seen = {(entry.method, entry.path, entry.handler) for entry in summaries}
        for entry in _extract_routes_from_iterable(raw_ws_routes):
            key = (entry.method, entry.path, entry.handler)
            if key not in seen:
                seen.add(key)
                summaries.append(entry)

    url_map = getattr(app, "url_map", None)
    iter_rules = getattr(url_map, "iter_rules", None)
    if callable(iter_rules):
        view_functions = getattr(app, "view_functions", None)
        views = view_functions if isinstance(view_functions, Mapping) else {}
        seen = {(entry.method, entry.path, entry.handler) for entry in summaries}
        for rule in cast("Iterable[Any]", iter_rules()):
            raw_path = getattr(rule, "rule", None)
            if not isinstance(raw_path, str):
                continue
            endpoint = str(getattr(rule, "endpoint", "") or "")
            view_fn = views.get(endpoint)
            handler_name = _format_handler_name(view_fn) if view_fn is not None else endpoint
            if bool(getattr(rule, "websocket", False)):
                methods_list = ["WS"]
            else:
                raw_methods = getattr(rule, "methods", None)
                if isinstance(raw_methods, Iterable) and not isinstance(raw_methods, (str, bytes)):
                    methods_list = sorted({str(m).upper() for m in raw_methods if str(m).strip()})
                else:
                    methods_list = ["GET"]
                if not methods_list:
                    methods_list = ["GET"]
            for method_name in methods_list:
                entry = _RouteSummary(
                    method=method_name,
                    path=raw_path,
                    handler=handler_name,
                    name=endpoint,
                    route_type=_route_type_for(method_name),
                )
                key = (entry.method, entry.path, entry.handler)
                if key not in seen:
                    seen.add(key)
                    summaries.append(entry)
    return summaries


def _get_state_value(app: Any, key: str) -> Any:
    """Safely look up ``key`` in ``app.state`` whether it is a mapping or attribute container."""
    state = getattr(app, "state", None)
    if state is None:
        return None
    if isinstance(state, Mapping):
        return state.get(key)
    getter = getattr(state, "get", None)
    if callable(getter):
        try:
            value = getter(key)
        except TypeError:
            value = None
        if value is not None:
            return value
    return getattr(state, key, None)


def _build_app_info(env: "VertebraEnv") -> _AppInfo:
    """Collect application runtime metadata for ``vtb info``."""
    app = env.app
    app_cls = type(app)
    app_type = f"{app_cls.__module__}.{app_cls.__qualname__}"
    mounts = getattr(app, "mounts", None)
    mount_count = len(mounts) if isinstance(mounts, Sequence) and not isinstance(mounts, (str, bytes)) else 0
    plugins = tuple(
        _PluginSummary(name=type(plugin).__name__, protocols=_plugin_protocols(plugin))
        for plugin in _iter_app_plugins(app)
    )
    return _AppInfo(
        app_path=env.app_path,
        app_type=app_type,
        vertebra_version=vertebra.__version__,
        python_version=platform.python_version(),
        debug=bool(env.debug or getattr(app, "debug", False)),
        route_count=len(_extract_routes(app)),
        mount_count=mount_count,
        plugins=plugins,
    )


def _format_info_text(payload: _AppInfo) -> str:
    """Format an ``_AppInfo`` record into a human-readable summary table."""
    rows: list[tuple[str, str]] = [
        ("App Path", payload.app_path),
        ("App Type", payload.app_type),
        ("Vertebra", payload.vertebra_version),
        ("Python", payload.python_version),
        ("Debug", "enabled" if payload.debug else "disabled"),
        ("Routes", str(payload.route_count)),
        ("Mounts", str(payload.mount_count)),
    ]
    label_width = max(len(label) for label, _ in rows)
    lines = [f"{label:<{label_width}}  {value}" for label, value in rows]
    if payload.plugins:
        lines.append("")
        lines.append("Plugins:")
        for plugin in payload.plugins:
            protocol_str = ", ".join(plugin.protocols) if plugin.protocols else "none"
            lines.append(f"  - {plugin.name} ({protocol_str})")
    else:
        lines.append(f"{'Plugins':<{label_width}}  none")
    return "\n".join(lines)


def _format_plain_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> list[str]:
    """Render an aligned plain-text table with a dashed divider line."""
    col_count = len(headers)
    widths = [
        max(len(headers[col]), *(len(row[col]) for row in rows)) if rows else len(headers[col])
        for col in range(col_count)
    ]
    lines = [
        "  ".join(f"{headers[col]:<{widths[col]}}" for col in range(col_count)).rstrip(),
        "  ".join("-" * widths[col] for col in range(col_count)).rstrip(),
    ]
    lines.extend("  ".join(f"{row[col]:<{widths[col]}}" for col in range(col_count)).rstrip() for row in rows)
    return lines


def _format_routes_text(entries: Sequence[_RouteSummary]) -> str:
    """Format route summaries into an aligned plain-text table."""
    if not entries:
        return ""
    headers = ("METHOD", "PATH", "NAME", "TYPE", "HANDLER", "TAGS")
    table_rows = [
        (entry.method, entry.path, entry.name or "-", entry.route_type, entry.handler, ", ".join(entry.tags))
        for entry in entries
    ]
    return "\n".join(_format_plain_table(headers, table_rows))


def _format_route_leaf(entry: _RouteSummary) -> str:
    """Format a single route leaf line for ``vtb routes --format tree``."""
    parts = [f"[{entry.method}]", f"({entry.route_type})"]
    if entry.handler:
        parts.append(entry.handler)
    if entry.name:
        parts.append(f"name={entry.name}")
    if entry.tags:
        parts.append(f"tags={', '.join(entry.tags)}")
    return " ".join(parts)


def _render_route_tree_node(node: _RouteTreeNode, prefix: str, lines: list[str]) -> None:
    """Recursively render sorted route leaves and child segments with box connectors."""
    sorted_routes = sorted(node.routes, key=lambda entry: (entry.method, entry.name, entry.handler))
    sorted_children = sorted(node.children.items(), key=lambda item: item[0])
    total_items = len(sorted_routes) + len(sorted_children)

    item_index = 0
    for entry in sorted_routes:
        is_last = item_index == total_items - 1
        connector = "└── " if is_last else "├── "
        lines.append(f"{prefix}{connector}{_format_route_leaf(entry)}")
        item_index += 1

    for segment, child_node in sorted_children:
        is_last = item_index == total_items - 1
        connector = "└── " if is_last else "├── "
        child_prefix = f"{prefix}{'    ' if is_last else '│   '}"
        lines.append(f"{prefix}{connector}{segment}")
        _render_route_tree_node(child_node, child_prefix, lines)
        item_index += 1


def _format_routes_tree(entries: Sequence[_RouteSummary]) -> str:
    """Format route summaries into a sorted path-segment tree."""
    if not entries:
        return ""
    root = _RouteTreeNode()
    for entry in entries:
        node = root
        for segment in (part for part in entry.path.split("/") if part):
            child = node.children.get(segment)
            if child is None:
                child = _RouteTreeNode()
                node.children[segment] = child
            node = child
        node.routes.append(entry)

    lines = ["/"]
    _render_route_tree_node(root, "", lines)
    return "\n".join(lines)


def _coerce_schema_dict(raw: Any) -> dict[str, Any]:
    """Convert a mapping returned by a schema builder into a plain string-keyed dictionary."""
    if isinstance(raw, Mapping):
        return {str(key): value for key, value in raw.items()}
    raise CLIError(
        f"Expected schema mapping, got {type(raw).__qualname__!r}.",
        exit_code=EXIT_CONFIG_ERROR,
    )


def _build_openapi_document(app: Any) -> dict[str, Any]:
    """Build the OpenAPI specification dictionary for ``app``."""
    openapi_mod = import_module("vertebra.framework.openapi")
    for plugin in _iter_app_plugins(app):
        if isinstance(plugin, openapi_mod.OpenAPIPlugin):
            return cast("dict[str, Any]", plugin.builder.build())
    private_builder = getattr(app, "_openapi_builder", None)
    private_build = getattr(private_builder, "build", None)
    if callable(private_build):
        return _coerce_schema_dict(private_build())
    if isinstance(app, Vertebra):
        raw_config = getattr(app, "openapi_config", None)
        resolved_config = raw_config if isinstance(raw_config, openapi_mod.OpenAPIConfig) else None
        return cast("dict[str, Any]", openapi_mod.OpenAPISpecBuilder.from_app(app, config=resolved_config).build())
    openapi_schema = getattr(app, "openapi_schema", None)
    to_schema = getattr(openapi_schema, "to_schema", None)
    if callable(to_schema):
        return _coerce_schema_dict(to_schema())
    openapi_fn = getattr(app, "openapi", None)
    if callable(openapi_fn):
        return _coerce_schema_dict(openapi_fn())
    raise CLIError(
        f"Unable to build OpenAPI schema for application of type {type(app).__qualname__!r}.",
        exit_code=EXIT_CONFIG_ERROR,
    )


def _build_asyncapi_document(app: Any) -> dict[str, Any]:
    """Build the AsyncAPI 3.1.0 specification dictionary for ``app``."""
    asyncapi_mod = import_module("vertebra.framework.asyncapi")
    for plugin in _iter_app_plugins(app):
        if isinstance(plugin, asyncapi_mod.AsyncAPIPlugin):
            return cast("dict[str, Any]", plugin.builder.build())
    state_builder = _get_state_value(app, "asyncapi_builder")
    build_fn = getattr(state_builder, "build", None)
    if callable(build_fn):
        return _coerce_schema_dict(build_fn())
    return cast("dict[str, Any]", asyncapi_mod.AsyncAPISpecBuilder().build())


def _policy_label(plan: SecurityRuntimePlan | None) -> str:
    if plan is None:
        return "unknown"
    if plan.is_excluded:
        return "exclude"
    if plan.is_public:
        return "public"
    if plan.is_optional:
        return "optional"
    return "required"


def _csrf_label(plan: SecurityRuntimePlan | None) -> str:
    if plan is None:
        return "-"
    if plan.issue_csrf_cookie:
        return "issue-cookie"
    if plan.csrf_required and plan.csrf_exempt_cookieless:
        return "required (cookieless-exempt)"
    if plan.csrf_required and plan.csrf_exempt_header_credentials:
        return "required (header-exempt)"
    if plan.csrf_required:
        return "required"
    return "-"


def _format_guard_name(guard: Any) -> str:
    if isinstance(guard, AuthorizationPredicate):
        name = getattr(guard, "__name__", None)
        if isinstance(name, str) and name:
            return name
        return repr(guard)
    name = getattr(guard, "__name__", None)
    if isinstance(name, str) and name:
        return name
    return type(guard).__name__


def _extract_user_guards(raw_guards: Any) -> tuple[str, ...]:
    if not isinstance(raw_guards, Iterable) or isinstance(raw_guards, (str, bytes)):
        return ()
    names: list[str] = []
    for guard in raw_guards:
        if getattr(guard, "__vertebra_internal_security_guard__", False):
            continue
        names.append(_format_guard_name(guard))
    return tuple(names)


def _mechanism_transport(mechanism: Any) -> str:
    session_capable = bool(getattr(mechanism, "session_capable", False))
    scheme_in = getattr(mechanism, "security_scheme_in", None)
    if session_capable or (isinstance(scheme_in, str) and scheme_in.strip().lower() == "cookie"):
        return "cookie"
    if bool(getattr(mechanism, "header_credential", False)):
        return "header"
    return "custom"


def _resolve_mechanism_transports(app: Any) -> dict[str, str]:
    state = getattr(app, "state", None)
    plugin = state.get("security_plugin") if isinstance(state, Mapping) else None
    if plugin is None:
        return {}
    raw_mechanisms = getattr(plugin, "mechanisms", None)
    if not isinstance(raw_mechanisms, Iterable) or isinstance(raw_mechanisms, (str, bytes)):
        return {}
    transports: dict[str, str] = {}
    for mechanism in raw_mechanisms:
        name = getattr(mechanism, "name", None)
        if isinstance(name, str) and name:
            transports[name] = _mechanism_transport(mechanism)
    return transports


def _extract_auth_modes(
    plan: SecurityRuntimePlan | None,
    mechanism_transports: Mapping[str, str],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    if plan is None or plan.is_excluded or plan.is_public:
        return (), ()
    modes: list[str] = []
    seen_modes: set[str] = set()
    for alternative in plan.alternatives:
        for requirement in alternative:
            if requirement.name not in seen_modes:
                seen_modes.add(requirement.name)
                modes.append(requirement.name)
    transports: list[str] = []
    seen_transports: set[str] = set()
    for mode in modes:
        transport = mechanism_transports.get(mode)
        if transport is not None and transport not in seen_transports:
            seen_transports.add(transport)
            transports.append(transport)
    return tuple(modes), tuple(transports)


def _format_modes_cell(
    entry: _SecurityRouteEntry,
    mechanism_transports: Mapping[str, str] | None,
) -> str:
    if not entry.auth_modes:
        return "-"
    parts: list[str] = []
    for idx, mode in enumerate(entry.auth_modes):
        transport = mechanism_transports.get(mode) if mechanism_transports is not None else None
        if transport is None and mechanism_transports is None:
            if len(entry.transports) == len(entry.auth_modes):
                transport = entry.transports[idx]
            elif len(entry.transports) == 1:
                transport = entry.transports[0]
        parts.append(f"{mode} ({transport})" if transport else mode)
    return ", ".join(parts)


def _build_security_routes_report(
    app: Any,
    *,
    mechanism_transports: Mapping[str, str] | None = None,
    method_filter: str | None = None,
    tag_filter: str | None = None,
) -> _SecurityRoutesReport:
    raw_routes = getattr(app, "routes", None)
    if not isinstance(raw_routes, Iterable) or isinstance(raw_routes, (str, bytes)):
        return _SecurityRoutesReport()

    resolved_transports = (
        mechanism_transports if mechanism_transports is not None else _resolve_mechanism_transports(app)
    )
    method_target = method_filter.strip().upper() if method_filter is not None else None
    tag_target = tag_filter.strip().lower() if tag_filter is not None else None
    entries: list[_SecurityRouteEntry] = []
    excluded_count = 0
    excluded_with_guards_count = 0

    for item in raw_routes:
        if isinstance(item, Route):
            path = item.path
            method = item.method.upper()
            raw_plan = item.opt.get(RUNTIME_PLAN_OPT_KEY)
            raw_guards: Any = item.guards
            item_tags = tuple(str(t) for t in item.tags)
        else:
            raw_path = getattr(item, "path", None)
            if not isinstance(raw_path, str):
                continue
            path = raw_path
            method = str(getattr(item, "method", "ANY")).upper()
            raw_opt = getattr(item, "opt", None)
            raw_plan = raw_opt.get(RUNTIME_PLAN_OPT_KEY) if isinstance(raw_opt, Mapping) else None
            raw_guards = getattr(item, "guards", ())
            item_tags = _normalize_tags(getattr(item, "tags", None))

        if method_target is not None and method != method_target:
            continue
        if tag_target is not None and not any(t.lower() == tag_target for t in item_tags):
            continue

        plan = raw_plan if isinstance(raw_plan, SecurityRuntimePlan) else None
        policy = _policy_label(plan)
        user_guards = _extract_user_guards(raw_guards)
        is_excluded = policy == "exclude"
        has_excluded_guards = is_excluded and bool(user_guards)
        if is_excluded:
            excluded_count += 1
        if has_excluded_guards:
            excluded_with_guards_count += 1
        auth_modes, transports = _extract_auth_modes(plan, resolved_transports)
        entries.append(
            _SecurityRouteEntry(
                path=path,
                method=method,
                policy=policy,
                auth=plan is not None and not plan.is_excluded and not plan.is_public,
                auth_modes=auth_modes,
                transports=transports,
                csrf=_csrf_label(plan),
                guards=user_guards,
                excluded_with_guards=has_excluded_guards,
            )
        )

    entries.sort(key=lambda entry: (entry.path, entry.method))
    return _SecurityRoutesReport(
        routes=tuple(entries),
        total=len(entries),
        excluded=excluded_count,
        excluded_with_guards=excluded_with_guards_count,
    )


def _format_security_report_text(
    report: _SecurityRoutesReport,
    *,
    mechanism_transports: Mapping[str, str] | None = None,
) -> str:
    headers = ("Path", "Method", "Policy", "Auth", "Modes", "CSRF", "Guards")
    rows: list[tuple[str, str, str, str, str, str, str]] = []
    for entry in report.routes:
        if entry.excluded_with_guards:
            guard_text = f"{len(entry.guards)} inherited (still denied)"
        elif entry.guards:
            guard_text = ", ".join(entry.guards)
        else:
            guard_text = "-"
        rows.append(
            (
                entry.path,
                entry.method,
                entry.policy,
                "yes" if entry.auth else "no",
                _format_modes_cell(entry, mechanism_transports),
                entry.csrf,
                guard_text,
            )
        )

    lines = _format_plain_table(headers, rows)
    lines.append("")
    lines.append(f"{report.total} routes, {report.excluded} excluded")
    if report.excluded_with_guards:
        plural = "s" if report.excluded_with_guards != 1 else ""
        lines.append(
            f"Warning: {report.excluded_with_guards} excluded route{plural} "
            "carries inherited guards that still deny it."
        )
    return "\n".join(lines)
