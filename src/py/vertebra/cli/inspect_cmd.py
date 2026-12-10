"""Application inspection CLI commands: ``vtb info``, ``vtb routes``, and ``vtb schema``."""

from __future__ import annotations

import platform
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

import click
import msgspec

import vertebra
from vertebra.cli.errors import EXIT_CONFIG_ERROR, CLIError
from vertebra.cli.plugin_registry import app_options
from vertebra.framework._app import Vertebra
from vertebra.framework._plugins import (
    CLIPluginProtocol,
    DIPlugin,
    InitPluginProtocol,
    OpenAPISchemaPlugin,
    PluginRegistry,
    ReceiveRoutePlugin,
    SerializationPlugin,
)
from vertebra.framework._router import Route
from vertebra.framework.asyncapi import AsyncAPIPlugin, AsyncAPISpecBuilder
from vertebra.framework.openapi import OpenAPIConfig, OpenAPIPlugin, OpenAPISpecBuilder
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import format_json

if TYPE_CHECKING:
    from vertebra.cli.plugin_registry import VertebraEnv

__all__ = ("info", "routes", "schema")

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
def info(env: VertebraEnv, as_json: bool = False) -> None:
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
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit route entries as JSON.")
def routes(
    env: VertebraEnv,
    method: str | None = None,
    tag: str | None = None,
    as_json: bool = False,
) -> None:
    """List application routes sorted by path and method."""
    entries = _extract_routes(env.app)
    if method is not None:
        method_target = method.strip().upper()
        entries = [entry for entry in entries if entry.method.upper() == method_target]
    if tag is not None:
        tag_target = tag.strip().lower()
        entries = [entry for entry in entries if any(t.lower() == tag_target for t in entry.tags)]

    entries.sort(key=lambda entry: (entry.path, entry.method))

    if as_json:
        click.echo(format_json(entries))
        return
    if not entries:
        click.echo("No routes matched.")
        return
    click.echo(_format_routes_text(entries))


@click.command("schema")
@app_options
@click.option(
    "--type",
    "schema_type",
    type=click.Choice(("openapi", "asyncapi"), case_sensitive=False),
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
    "--output",
    "output",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Write the rendered specification to a UTF-8 file instead of stdout.",
)
def schema(
    env: VertebraEnv,
    schema_type: str = "openapi",
    output_format: str = "json",
    output: Path | None = None,
) -> None:
    """Export the application OpenAPI or AsyncAPI specification."""
    normalized_type = schema_type.lower()
    if normalized_type == "openapi":
        doc = _build_openapi_document(env.app)
    elif normalized_type == "asyncapi":
        doc = _build_asyncapi_document(env.app)
    else:
        raise CLIError(
            f"Unsupported schema type {schema_type!r}.",
            hint="Use --type openapi or --type asyncapi.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    normalized_format = output_format.lower()
    if normalized_format == "json":
        rendered = format_json(doc)
    elif normalized_format == "yaml":
        yaml_mod = import_optional("yaml")
        if yaml_mod is None:
            raise CLIError(
                "YAML export requires PyYAML.",
                hint="Install PyYAML or use --format json.",
                exit_code=EXIT_CONFIG_ERROR,
            )
        rendered = str(yaml_mod.safe_dump(doc, sort_keys=False))
    else:
        raise CLIError(
            f"Unsupported output format {output_format!r}.",
            hint="Use --format json or --format yaml.",
            exit_code=EXIT_CONFIG_ERROR,
        )

    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(rendered, encoding="utf-8")
        return
    click.echo(rendered)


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
    tags: tuple[str, ...] = ()


def _iter_app_plugins(app: Any) -> list[Any]:
    """Return deduplicated plugin instances attached to ``app``."""
    plugins_attr = getattr(app, "plugins", None)
    if plugins_attr is None:
        return []
    if isinstance(plugins_attr, PluginRegistry):
        return list(plugins_attr.plugins)
    inner = getattr(plugins_attr, "plugins", None)
    if isinstance(inner, Sequence) and not isinstance(inner, (str, bytes)):
        return list(inner)
    if isinstance(plugins_attr, Sequence) and not isinstance(plugins_attr, (str, bytes)):
        return list(plugins_attr)

    collected: list[Any] = []
    seen_ids: set[int] = set()
    for bucket_name in ("init", "cli", "receive_route", "serialization", "di", "openapi"):
        bucket = getattr(plugins_attr, bucket_name, None)
        if isinstance(bucket, Iterable) and not isinstance(bucket, (str, bytes, Mapping)):
            for entry in bucket:
                entry_id = id(entry)
                if entry_id not in seen_ids:
                    seen_ids.add(entry_id)
                    collected.append(entry)
    if collected:
        return collected
    if isinstance(plugins_attr, Iterable) and not isinstance(plugins_attr, (str, bytes, Mapping)):
        return list(plugins_attr)
    return []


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
                summaries.append(
                    _RouteSummary(
                        method=str(method_key).upper(),
                        path=full_path,
                        handler=_format_handler_name(handler_target),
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
        tags = _normalize_tags(getattr(route, "tags", None))
        single_method = getattr(route, "method", None)
        multi_methods = getattr(route, "methods", None)
        if isinstance(single_method, str) and single_method:
            summaries.append(
                _RouteSummary(
                    method=single_method.upper(),
                    path=full_path,
                    handler=_format_handler_name(handler_target),
                    tags=tags,
                )
            )
        elif isinstance(multi_methods, Iterable) and not isinstance(multi_methods, (str, bytes)):
            summaries.extend(
                _RouteSummary(
                    method=item,
                    path=full_path,
                    handler=_format_handler_name(handler_target),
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
                    tags=tags,
                )
            )
    return summaries


def _extract_routes(app: Any) -> list[_RouteSummary]:
    """Extract normalized route summaries from a Vertebra or host framework application."""
    raw_routes = getattr(app, "routes", None)
    if not isinstance(raw_routes, Iterable) or isinstance(raw_routes, (str, bytes)):
        return []
    return _extract_routes_from_iterable(raw_routes)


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


def _build_app_info(env: VertebraEnv) -> _AppInfo:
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


def _format_routes_text(entries: Sequence[_RouteSummary]) -> str:
    """Format route summaries into an aligned plain-text table."""
    headers = ("METHOD", "PATH", "HANDLER", "TAGS")
    table_rows = [(entry.method, entry.path, entry.handler, ", ".join(entry.tags)) for entry in entries]
    widths = [max(len(headers[col]), *(len(row[col]) for row in table_rows)) for col in range(len(headers))]
    header_line = "  ".join(f"{headers[col]:<{widths[col]}}" for col in range(len(headers))).rstrip()
    divider_line = "  ".join("-" * widths[col] for col in range(len(headers))).rstrip()
    body_lines = ["  ".join(f"{row[col]:<{widths[col]}}" for col in range(len(headers))).rstrip() for row in table_rows]
    return "\n".join([header_line, divider_line, *body_lines])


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
    for plugin in _iter_app_plugins(app):
        if isinstance(plugin, OpenAPIPlugin):
            return plugin.builder.build()
    private_builder = getattr(app, "_openapi_builder", None)
    private_build = getattr(private_builder, "build", None)
    if callable(private_build):
        return _coerce_schema_dict(private_build())
    if isinstance(app, Vertebra):
        raw_config = getattr(app, "openapi_config", None)
        resolved_config = raw_config if isinstance(raw_config, OpenAPIConfig) else None
        return OpenAPISpecBuilder.from_app(app, config=resolved_config).build()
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
    """Build the AsyncAPI 3.0.0 specification dictionary for ``app``."""
    for plugin in _iter_app_plugins(app):
        if isinstance(plugin, AsyncAPIPlugin):
            return plugin.builder.build()
    state_builder = _get_state_value(app, "asyncapi_builder")
    build_fn = getattr(state_builder, "build", None)
    if callable(build_fn):
        return _coerce_schema_dict(build_fn())
    return AsyncAPISpecBuilder().build()
