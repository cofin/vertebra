"""CLI commands for inspecting MCP tools, resources, and skills (vtb ai mcp)."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Mapping
from pathlib import Path
from typing import Any

import anyio
import click

from vertebra.agent.core.schema import validate_tool_descriptions
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import is_litestar_mcp_app
from vertebra.cli.plugin_registry import VertebraEnv, VertebraGroup, app_options
from vertebra.utils.serializers import encode_json, format_json

__all__ = (
    "export_tool_spec",
    "is_litestar_mcp_app",
    "list_mcp_resources",
    "list_mcp_skills",
    "list_mcp_tools",
    "mcp",
)


@click.group(cls=VertebraGroup)
def mcp() -> None:
    """Model Context Protocol (MCP) inspection and schema export utilities."""


@mcp.command("list-tools")
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit tool descriptors as JSON")
def list_mcp_tools(env: VertebraEnv, as_json: bool) -> None:
    """List MCP tools registered on the discovered application."""
    tools = _collect_mcp_tools(env.app, env.app_path)
    if as_json:
        click.echo(format_json(tools))
        return
    if not tools:
        click.echo("No MCP tools registered.")
        return
    for entry in tools:
        desc = entry.get("description") or ""
        first_line = desc.splitlines()[0].strip() if desc else ""
        click.echo(f"{entry['name']}: {first_line}" if first_line else str(entry["name"]))


@mcp.command("list-resources")
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit resource descriptors as JSON")
def list_mcp_resources(env: VertebraEnv, as_json: bool) -> None:
    """List MCP resources registered on the discovered application."""
    resources = _collect_mcp_resources(env.app, env.app_path)
    if as_json:
        click.echo(format_json(resources))
        return
    if not resources:
        click.echo("No MCP resources registered.")
        return
    for entry in resources:
        mime = entry.get("mimeType") or ""
        suffix = f" ({mime})" if mime else ""
        click.echo(f"{entry['uri']}{suffix}")


@mcp.command("list-skills")
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit skill descriptors as JSON")
def list_mcp_skills(env: VertebraEnv, as_json: bool) -> None:
    """List MCP skill packages registered on the discovered application."""
    skills = _collect_mcp_skills(env.app, env.app_path)
    if as_json:
        click.echo(format_json(skills))
        return
    if not skills:
        click.echo("No MCP skills registered.")
        return
    for entry in skills:
        desc = entry.get("description") or ""
        first_line = desc.splitlines()[0].strip() if desc else ""
        click.echo(f"{entry['name']}: {first_line}" if first_line else str(entry["name"]))


@mcp.command("export-tool-spec")
@app_options
@click.option("--compact", is_flag=True, default=False, help="Emit compact single-line JSON output")
@click.option(
    "--strict-bounds",
    is_flag=True,
    default=False,
    help="Fail when any tool or nested JSON Schema description exceeds default character limits",
)
@click.option(
    "--output",
    "output_path",
    type=click.Path(dir_okay=False),
    default=None,
    help="Write exported specification to a file instead of stdout",
)
def export_tool_spec(
    env: VertebraEnv,
    compact: bool,
    strict_bounds: bool,
    output_path: str | None,
) -> None:
    """Export registered MCP tool specifications as JSON."""
    tools = _collect_mcp_tools(env.app, env.app_path)
    if strict_bounds:
        violations = validate_tool_descriptions(tools)
        if violations:
            msg = "Tool description bounds exceeded:\n" + "\n".join(f"- {item}" for item in violations)
            raise click.ClickException(msg)
    payload = {"tools": tools}
    rendered = encode_json(payload) if compact else format_json(payload)
    if output_path is not None:
        Path(output_path).write_text(rendered + "\n", encoding="utf-8")
        return
    click.echo(rendered)


def _resolve_litestar_mcp_plugin(target: Any) -> Any | None:
    state = getattr(target, "state", None)
    if state is not None and hasattr(state, "get"):
        plugin = state.get("litestar_mcp_plugin")
        if plugin is not None:
            return plugin
    for plugin in getattr(target, "plugins", ()) or ():
        if type(plugin).__module__.startswith("litestar_mcp"):
            return plugin
    return None


def _serialize_tool_item(item: Any) -> dict[str, Any]:
    if isinstance(item, Mapping):
        return dict(item)
    entry: dict[str, Any] = {
        "name": str(getattr(item, "name", "")),
        "description": str(getattr(item, "description", "") or ""),
        "inputSchema": dict(getattr(item, "input_schema", None) or getattr(item, "inputSchema", None) or {}),
    }
    title = getattr(item, "title", None)
    if title:
        entry["title"] = str(title)
    output_schema = getattr(item, "output_schema", None)
    if output_schema is None:
        output_schema = getattr(item, "outputSchema", None)
    if output_schema is not None:
        entry["outputSchema"] = dict(output_schema)
    spec = getattr(item, "spec", None)
    annotations_obj = getattr(spec, "annotations", None) if spec is not None else getattr(item, "annotations", None)
    if annotations_obj is not None and hasattr(annotations_obj, "to_mcp_dict"):
        ann_dict = annotations_obj.to_mcp_dict()
        if ann_dict:
            entry["annotations"] = ann_dict
    elif isinstance(annotations_obj, Mapping) and annotations_obj:
        entry["annotations"] = dict(annotations_obj)
    meta = getattr(item, "meta", None)
    if isinstance(meta, Mapping) and meta:
        entry["_meta"] = dict(meta)
    return entry


def _collect_mcp_tools(target: Any, app_label: str) -> list[dict[str, Any]]:
    services = AgentServices.from_app(target)
    if services is not None and services.mcp is not None:
        return [_serialize_tool_item(item) for item in services.mcp.registry.list_tools()]
    if is_litestar_mcp_app(target):
        plugin = _resolve_litestar_mcp_plugin(target)
        for attr in ("discovered_tools", "tools"):
            raw = getattr(plugin, attr, None)
            if isinstance(raw, Mapping):
                return [_serialize_tool_item(val) for val in raw.values()]
            if isinstance(raw, (list, tuple)):
                return [_serialize_tool_item(val) for val in raw]
        return []
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


def _collect_mcp_resources(target: Any, app_label: str) -> list[dict[str, Any]]:
    services = AgentServices.from_app(target)
    if services is not None and services.mcp is not None:
        core = services.mcp
        items = list(core.registry.list_resources())
        if core.config.skills_enabled and core.skill_catalog is not None:
            seen = {entry.uri for entry in items}
            items.extend(skill_res for skill_res in core.skill_catalog.resource_entries() if skill_res.uri not in seen)
        items.sort(key=lambda entry: entry.uri)
        return [
            {
                "uri": entry.uri,
                "name": entry.name,
                "description": entry.description,
                "mimeType": entry.mimeType,
            }
            for entry in items
        ]
    if is_litestar_mcp_app(target):
        plugin = _resolve_litestar_mcp_plugin(target)
        for attr in ("discovered_resources", "resources"):
            raw = getattr(plugin, attr, None)
            values = (
                list(raw.values())
                if isinstance(raw, Mapping)
                else (list(raw) if isinstance(raw, (list, tuple)) else None)
            )
            if values is not None:
                return [
                    dict(item)
                    if isinstance(item, Mapping)
                    else {
                        "uri": str(getattr(item, "uri", "")),
                        "name": str(getattr(item, "name", "")),
                        "description": str(getattr(item, "description", "") or ""),
                        "mimeType": str(getattr(item, "mimeType", None) or getattr(item, "mime_type", "") or ""),
                    }
                    for item in values
                ]
        return []
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


def _collect_mcp_skills(target: Any, app_label: str) -> list[dict[str, Any]]:
    services = AgentServices.from_app(target)
    if services is not None and services.mcp is not None:
        core = services.mcp
        if core.skill_catalog is None:
            return []
        return [
            {
                "name": skill.name,
                "description": skill.description,
                "files": sorted(skill.files.keys()),
                **({"title": skill.title} if skill.title else {}),
                **({"tags": list(skill.tags)} if skill.tags else {}),
            }
            for skill in core.skill_catalog.list_skills()
        ]
    if is_litestar_mcp_app(target):
        plugin = _resolve_litestar_mcp_plugin(target)
        catalog = getattr(plugin, "skill_catalog", None)
        if catalog is not None and callable(getattr(catalog, "list_skills", None)):
            raw_skills = catalog.list_skills()
            if inspect.isawaitable(raw_skills):
                raw_skills = anyio.run(_await_value, raw_skills)
        elif catalog is not None and callable(getattr(catalog, "preloaded_skills", None)):
            raw_skills = catalog.preloaded_skills()
            if inspect.isawaitable(raw_skills):
                raw_skills = anyio.run(_await_value, raw_skills)
        else:
            raw_skills = getattr(plugin, "skills", ()) or ()
        raw_skills = raw_skills or ()
        values = list(raw_skills.values()) if isinstance(raw_skills, Mapping) else list(raw_skills)
        return [
            dict(item)
            if isinstance(item, Mapping)
            else {
                "name": str(getattr(item, "name", "")),
                "description": str(getattr(item, "description", "") or ""),
                "files": sorted(getattr(item, "files", ()) or ()),
            }
            for item in values
        ]
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


async def _await_value(awaitable: Awaitable[Any]) -> Any:
    return await awaitable
