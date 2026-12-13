"""CLI commands for inspecting, validating, invoking, and installing MCP servers (vtb ai mcp)."""

from __future__ import annotations

import inspect
import os
import shlex
import sys
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

import anyio
import click
import msgspec

from vertebra.agent.core.schema import validate_tool_descriptions
from vertebra.agent.mcp.client import CallToolResult, MCPClient, MCPClientError, validate_mcp_server_url
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.validator import MCPValidationReport, validate_mcp_readiness
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import is_litestar_mcp_app
from vertebra.cli.plugin_registry import (
    VertebraEnv,
    VertebraGroup,
    app_options,
    command_app_options_provided,
    resolve_cli_app_path,
    resolve_command_env,
)
from vertebra.utils.serializers import decode_json, encode_json, format_json

if TYPE_CHECKING:
    from vertebra.agent.mcp.routes import MCPBindingsConfig

__all__ = (
    "call_mcp_tool",
    "export_tool_spec",
    "inspect_mcp",
    "install_mcp",
    "is_litestar_mcp_app",
    "list_mcp_resources",
    "list_mcp_skills",
    "list_mcp_tools",
    "mcp",
    "validate_mcp",
)

type _InstallHost = Literal["claude", "cursor", "gemini", "vscode"]

_MAX_INSPECT_PAGES = 100


@click.group(cls=VertebraGroup)
def mcp() -> None:
    """Model Context Protocol (MCP) inspection, validation, invocation, and host install utilities."""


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


@mcp.command("validate")
@app_options
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit readiness report as JSON")
@click.option(
    "--strict",
    is_flag=True,
    default=False,
    help="Treat readiness warnings as validation failures",
)
def validate_mcp(ctx: click.Context, as_json: bool, strict: bool) -> None:
    """Validate MCP deployment readiness (OAuth RFC 9728, schemas, bounds, annotations, and UI links)."""
    env = resolve_command_env(ctx)
    service, bindings = _resolve_mcp_target(env.app, env.app_path)
    report = validate_mcp_readiness(service, bindings=bindings)
    failed = bool(report.errors) or (strict and bool(report.warnings))
    if as_json:
        click.echo(format_json(report.to_dict()))
    else:
        _render_validation_report(report, failed=failed)
    if failed:
        ctx.exit(1)


@mcp.command("inspect")
@app_options
@click.option("--url", default=None, help="Remote MCP Streamable HTTP endpoint URL")
@click.option("--token", "bearer_token", default=None, help="Optional Bearer token for remote --url requests")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="Request timeout in seconds")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit inspection report as JSON")
def inspect_mcp(
    ctx: click.Context,
    url: str | None,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    """Inspect a local MCP app (in-memory) or remote MCP server URL for capabilities, tools, resources, and prompts."""
    if url is not None and command_app_options_provided(ctx):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    target: Any
    if url is not None:
        target = url
    else:
        env = resolve_command_env(ctx)
        service, _bindings = _resolve_mcp_target(env.app, env.app_path)
        target = service

    try:
        payload = anyio.run(_inspect_mcp_target, target, bearer_token, timeout_s)
    except (MCPClientError, ValueError, OSError) as exc:
        msg = f"MCP inspect failed: {exc}"
        raise click.ClickException(msg) from exc

    if as_json:
        click.echo(format_json(payload))
        return
    _render_inspection_payload(payload)


@mcp.command("call")
@click.argument("tool_name")
@app_options
@click.option("--url", default=None, help="Remote MCP Streamable HTTP endpoint URL")
@click.option("--args", "raw_args", default=None, help="JSON object of arguments passed to the tool")
@click.option("--token", "bearer_token", default=None, help="Optional Bearer token for remote --url requests")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="Request timeout in seconds")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw MCP tool result as JSON")
def call_mcp_tool(
    ctx: click.Context,
    tool_name: str,
    url: str | None,
    raw_args: str | None,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    """Invoke an MCP tool on a local application (in-memory) or remote Streamable HTTP server."""
    if url is not None and command_app_options_provided(ctx):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    arguments = _parse_tool_call_args(raw_args)

    target: Any
    if url is not None:
        target = url
    else:
        env = resolve_command_env(ctx)
        service, _bindings = _resolve_mcp_target(env.app, env.app_path)
        target = service

    try:
        result = anyio.run(_call_mcp_tool_target, target, tool_name, arguments, bearer_token, timeout_s)
    except (MCPClientError, ValueError, OSError) as exc:
        msg = f"MCP tool call failed: {exc}"
        raise click.ClickException(msg) from exc

    if as_json:
        click.echo(format_json(result.to_dict()))
    elif result.structured_content is not None:
        click.echo(format_json(result.structured_content))
    elif result.text:
        click.echo(result.text)
    else:
        click.echo(format_json(result.to_dict()))

    if result.is_error:
        ctx.exit(1)


@mcp.command("install")
@click.option(
    "--host",
    type=click.Choice(("claude", "cursor", "gemini", "vscode"), case_sensitive=False),
    required=True,
    help="Target host application configuration format",
)
@click.option("--name", "server_name", default=None, help="Server identifier key written to host configuration")
@app_options
@click.option("--url", default=None, help="Remote MCP Streamable HTTP endpoint URL to register")
@click.option("--command", default=None, help="Explicit stdio command string to register")
@click.option(
    "--config-path",
    type=click.Path(dir_okay=False, path_type=Path),
    default=None,
    help="Override destination host JSON config file path",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Print the proposed merged JSON configuration without modifying disk",
)
def install_mcp(
    ctx: click.Context,
    host: str,
    server_name: str | None,
    url: str | None,
    command: str | None,
    config_path: Path | None,
    dry_run: bool,
) -> None:
    """Register a local or remote MCP server into Claude, Cursor, Gemini CLI, or VS Code config."""
    host_key: _InstallHost = _coerce_install_host(host)
    has_app_opt = command_app_options_provided(ctx)
    selected_sources = sum(bool(flag) for flag in (url is not None, command is not None, has_app_opt))
    if selected_sources > 1:
        msg = "Options '--url', '--command', and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    entry_name, entry_payload = _build_install_entry(
        ctx,
        host=host_key,
        server_name=server_name,
        url=url,
        command=command,
    )
    target_path = config_path if config_path is not None else _default_host_config_path(host_key)
    section_key = "servers" if host_key == "vscode" else "mcpServers"
    merged = _merge_host_config(
        target_path, section_key=section_key, entry_name=entry_name, entry_payload=entry_payload
    )
    rendered = format_json(merged)

    if dry_run:
        click.echo(rendered)
        return

    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(rendered + "\n", encoding="utf-8")
    click.echo(f"Installed MCP server {entry_name!r} for {host_key} in {target_path}")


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


def _coerce_install_host(raw: str) -> _InstallHost:
    normalized = raw.strip().lower()
    if normalized == "claude":
        return "claude"
    if normalized == "cursor":
        return "cursor"
    if normalized == "gemini":
        return "gemini"
    if normalized == "vscode":
        return "vscode"
    msg = f"Unsupported MCP host {raw!r}; expected one of claude, cursor, gemini, vscode."
    raise click.UsageError(msg)


def _resolve_mcp_target(target: Any, app_label: str) -> tuple[MCPCore | MCPServer, MCPBindingsConfig | None]:
    if isinstance(target, MCPServer):
        return target, target.bindings
    if isinstance(target, MCPCore):
        return target, None
    services = AgentServices.from_app(target)
    if services is not None and services.mcp is not None:
        bindings = _discover_mcp_bindings(target, services.mcp)
        state = getattr(target, "state", None)
        mcp_server = state.get("mcp_server") if isinstance(state, Mapping) else getattr(state, "mcp_server", None)
        if isinstance(mcp_server, MCPServer) and mcp_server.core is services.mcp:
            return mcp_server, bindings if bindings is not None else mcp_server.bindings
        return services.mcp, bindings
    msg = f"Application {app_label!r} does not expose an MCP service."
    raise click.ClickException(msg)


def _discover_mcp_bindings(app: Any, core: MCPCore) -> MCPBindingsConfig | None:
    plugins_attr = getattr(app, "plugins", None)
    raw_plugins = getattr(plugins_attr, "plugins", plugins_attr) if plugins_attr is not None else ()
    if isinstance(raw_plugins, (list, tuple, set, frozenset)):
        for plugin in raw_plugins:
            handler = getattr(plugin, "mcp_http_handler", None)
            if handler is not None and getattr(handler, "service", None) is core:
                bindings: MCPBindingsConfig | None = getattr(handler, "bindings", None)
                if bindings is not None:
                    return bindings
            cfg = getattr(plugin, "config", None)
            cfg_bindings: MCPBindingsConfig | None = getattr(cfg, "mcp_bindings", None)
            if cfg_bindings is not None and getattr(plugin, "mcp_service", None) is core:
                return cfg_bindings
    return None


def _parse_tool_call_args(raw_args: str | None) -> dict[str, Any]:
    if raw_args is None:
        return {}
    try:
        parsed = decode_json(raw_args)
    except (ValueError, msgspec.DecodeError) as exc:
        msg = f"Invalid JSON for '--args': {exc}"
        raise click.ClickException(msg) from exc
    if not isinstance(parsed, dict):
        msg = "Option '--args' must decode to a JSON object."
        raise click.ClickException(msg)
    return parsed


async def _collect_paginated(
    fetcher: Callable[[str | None], Awaitable[dict[str, Any]]],
    key: str,
) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(_MAX_INSPECT_PAGES):
        page = await fetcher(cursor)
        items = page.get(key)
        if isinstance(items, list):
            collected.extend(dict(entry) for entry in items if isinstance(entry, Mapping))
        next_cursor = page.get("nextCursor")
        if not isinstance(next_cursor, str) or not next_cursor:
            break
        cursor = next_cursor
    return collected


async def _inspect_mcp_target(
    target: Any,
    bearer_token: str | None,
    timeout_s: float,
) -> dict[str, Any]:
    token_provider = (lambda: bearer_token) if bearer_token else None
    async with MCPClient(
        target,
        token_provider=token_provider,
        timeout_s=timeout_s,
        allow_private_addresses=True,
    ) as client:
        init_result = await client.initialize()
        raw_caps = init_result.get("capabilities")
        capabilities = dict(raw_caps) if isinstance(raw_caps, Mapping) else {}
        raw_info = init_result.get("serverInfo")
        server_info = dict(raw_info) if isinstance(raw_info, Mapping) else {}
        protocol_version = str(init_result.get("protocolVersion") or "")

        tools = (
            await _collect_paginated(client.list_tools, "tools")
            if (not capabilities or "tools" in capabilities)
            else []
        )
        resources = await _collect_paginated(client.list_resources, "resources") if "resources" in capabilities else []
        templates: list[dict[str, Any]] = []
        if "resources" in capabilities:
            try:
                templates = await _collect_paginated(client.list_resource_templates, "resourceTemplates")
            except MCPClientError as exc:
                if exc.code != -32601:
                    raise
        prompts = await _collect_paginated(client.list_prompts, "prompts") if "prompts" in capabilities else []
        return {
            "protocolVersion": protocol_version,
            "serverInfo": server_info,
            "capabilities": capabilities,
            "tools": tools,
            "resources": resources,
            "resourceTemplates": templates,
            "prompts": prompts,
        }


async def _call_mcp_tool_target(
    target: Any,
    tool_name: str,
    arguments: dict[str, Any],
    bearer_token: str | None,
    timeout_s: float,
) -> CallToolResult:
    token_provider = (lambda: bearer_token) if bearer_token else None
    async with MCPClient(
        target,
        token_provider=token_provider,
        timeout_s=timeout_s,
        allow_private_addresses=True,
    ) as client:
        return await client.call_tool(tool_name, arguments)


def _render_validation_report(report: MCPValidationReport, *, failed: bool) -> None:
    status = "FAIL" if failed else "PASS"
    click.echo(f"MCP readiness validation for {report.server_name} (v{report.server_version}): {status}")
    for finding in report.findings:
        subject_suffix = f" ({finding.subject})" if finding.subject else ""
        click.echo(f"  [{finding.severity.upper()}] {finding.code}{subject_suffix}: {finding.message}")
        if finding.hint:
            click.echo(f"    hint: {finding.hint}")
    click.echo(
        f"Summary: {len(report.errors)} error(s), {len(report.warnings)} warning(s), {len(report.infos)} info(s)"
    )


def _render_inspection_payload(payload: Mapping[str, Any]) -> None:
    info = payload.get("serverInfo")
    name = str(info.get("name") or "(unnamed)") if isinstance(info, Mapping) else "(unnamed)"
    version = str(info.get("version") or "") if isinstance(info, Mapping) else ""
    proto = str(payload.get("protocolVersion") or "")
    header = f"{name} (v{version})" if version else name
    if proto:
        header = f"{header} [MCP {proto}]"
    click.echo(header)

    caps = payload.get("capabilities")
    if isinstance(caps, Mapping) and caps:
        click.echo(f"Capabilities: {', '.join(sorted(str(k) for k in caps))}")

    tools = payload.get("tools") or ()
    click.echo(f"Tools ({len(tools)}):")
    for item in tools:
        if isinstance(item, Mapping):
            desc = str(item.get("description") or "").splitlines()[0].strip() if item.get("description") else ""
            click.echo(f"  - {item.get('name')}: {desc}" if desc else f"  - {item.get('name')}")

    resources = payload.get("resources") or ()
    click.echo(f"Resources ({len(resources)}):")
    for item in resources:
        if isinstance(item, Mapping):
            mime = str(item.get("mimeType") or "")
            suffix = f" ({mime})" if mime else ""
            click.echo(f"  - {item.get('uri')}{suffix}")

    templates = payload.get("resourceTemplates") or ()
    if templates:
        click.echo(f"Resource Templates ({len(templates)}):")
        for item in templates:
            if isinstance(item, Mapping):
                click.echo(f"  - {item.get('uriTemplate')}")

    prompts = payload.get("prompts") or ()
    click.echo(f"Prompts ({len(prompts)}):")
    for item in prompts:
        if isinstance(item, Mapping):
            desc = str(item.get("description") or "").splitlines()[0].strip() if item.get("description") else ""
            click.echo(f"  - {item.get('name')}: {desc}" if desc else f"  - {item.get('name')}")


def _default_host_config_path(host: _InstallHost) -> Path:
    if host == "claude":
        platform = sys.platform
        if platform == "darwin":
            return Path.home() / "Library" / "Application Support" / "Claude" / "claude_desktop_config.json"
        if platform == "win32":
            appdata = os.environ.get("APPDATA") or str(Path.home())
            return Path(appdata) / "Claude" / "claude_desktop_config.json"
        return Path.home() / ".config" / "Claude" / "claude_desktop_config.json"
    if host == "cursor":
        return Path.home() / ".cursor" / "mcp.json"
    if host == "gemini":
        return Path.home() / ".gemini" / "settings.json"
    return Path.cwd() / ".vscode" / "mcp.json"


def _build_install_entry(
    ctx: click.Context,
    *,
    host: _InstallHost,
    server_name: str | None,
    url: str | None,
    command: str | None,
) -> tuple[str, dict[str, Any]]:
    if url is not None:
        try:
            validated_url = validate_mcp_server_url(url, allow_private_addresses=True)
        except ValueError as exc:
            raise click.ClickException(str(exc)) from exc
        resolved_name = server_name or (urlsplit(validated_url).hostname or "vertebra-mcp")
        if host == "gemini":
            return resolved_name, {"httpUrl": validated_url}
        return resolved_name, {"type": "http", "url": validated_url}

    if command is not None:
        try:
            parts = shlex.split(command)
        except ValueError as exc:
            msg = f"Invalid '--command' string: {exc}"
            raise click.ClickException(msg) from exc
        if not parts:
            msg = "Option '--command' must not be empty."
            raise click.ClickException(msg)
        cmd, args = parts[0], parts[1:]
        resolved_name = server_name or Path(cmd).name or "vertebra-mcp"
        if host == "vscode":
            return resolved_name, {"type": "stdio", "command": cmd, "args": args}
        return resolved_name, {"command": cmd, "args": args}

    cmd_app_path = ctx.meta.get("_vertebra_cmd_app_path")
    app_path = str(cmd_app_path) if isinstance(cmd_app_path, str) and cmd_app_path else resolve_cli_app_path(ctx=ctx)
    inferred_name: str | None = server_name
    if inferred_name is None:
        try:
            env = resolve_command_env(ctx)
            services = AgentServices.from_app(env.app)
            if services is not None and services.mcp is not None:
                inferred_name = services.mcp.config.server_name
            elif isinstance(env.app, MCPServer):
                inferred_name = env.app.name
            elif isinstance(env.app, MCPCore):
                inferred_name = env.app.config.server_name
        except click.ClickException:
            inferred_name = None
    final_name = inferred_name or app_path.rsplit(":", 1)[0].rsplit(".", 1)[-1] or "vertebra-mcp"
    stdio_args = ["run", app_path, "--stdio"]
    if host == "vscode":
        return final_name, {"type": "stdio", "command": "vtb", "args": stdio_args}
    return final_name, {"command": "vtb", "args": stdio_args}


def _merge_host_config(
    target_path: Path,
    *,
    section_key: str,
    entry_name: str,
    entry_payload: dict[str, Any],
) -> dict[str, Any]:
    existing: dict[str, Any] = {}
    if target_path.exists():
        raw_text = target_path.read_text(encoding="utf-8")
        if raw_text.strip():
            try:
                decoded = decode_json(raw_text)
            except (ValueError, msgspec.DecodeError) as exc:
                msg = f"Existing config file {target_path} does not contain valid JSON: {exc}"
                raise click.ClickException(msg) from exc
            if not isinstance(decoded, dict):
                msg = f"Existing config file {target_path} must contain a top-level JSON object."
                raise click.ClickException(msg)
            existing = decoded

    raw_section = existing.get(section_key)
    if raw_section is None:
        section: dict[str, Any] = {}
    elif isinstance(raw_section, Mapping):
        section = dict(raw_section)
    else:
        msg = f"Existing key {section_key!r} in {target_path} must be a JSON object."
        raise click.ClickException(msg)

    section[entry_name] = entry_payload
    return {**existing, section_key: section}
