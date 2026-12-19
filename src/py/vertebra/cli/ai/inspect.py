"""Unified AI surface inspection command (vtb ai inspect)."""

from collections.abc import Awaitable, Callable, Mapping
from typing import Any
from urllib.parse import urlparse

import click
from rich.table import Table

from vertebra.agent.a2a.service import serialize_struct
from vertebra.agent.acp.service import ACPService
from vertebra.agent.mcp.client import MCPClient, MCPClientError
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import is_litestar_mcp_app
from vertebra.cli.ai._helpers import (
    adapter_auth_mode,
    adapter_dev_loop_supported,
    collect_litestar_mcp_prompts,
    collect_mcp_resources,
    collect_mcp_skills,
    collect_mcp_tools,
    fetch_remote_json,
    find_mcp_target,
    resolve_a2a_card_url,
    resolve_litestar_mcp_plugin,
)
from vertebra.cli.plugin_registry import app_options, command_app_options_provided, resolve_command_env
from vertebra.cli.theme import console
from vertebra.utils.concurrency import run_async
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import format_json, to_json_builtins

__all__ = ("inspect",)

_MAX_INSPECT_PAGES = 100
_LOCAL_SURFACES: tuple[str, ...] = ("mcp", "a2a", "acp", "bots")


class _SurfaceChoice(click.Choice[str]):
    def convert(
        self,
        value: Any,
        param: click.Parameter | None,
        ctx: click.Context | None,
    ) -> Any:
        if isinstance(value, str) and "," in value:
            parts = [part.strip() for part in value.split(",") if part.strip()]
            if not parts:
                return super().convert(value, param, ctx)
            return tuple(super(_SurfaceChoice, self).convert(part, param, ctx) for part in parts)
        return super().convert(value, param, ctx)


@click.command("inspect")
@app_options
@click.option("--url", default=None, help="Remote MCP Streamable HTTP or A2A Agent Card URL")
@click.option(
    "--only",
    "only_surfaces",
    multiple=True,
    type=_SurfaceChoice(["mcp", "a2a", "acp", "bots"], case_sensitive=False),
    help="Limit inspection to one or more surfaces (repeatable or comma-separated: mcp, a2a, acp, bots)",
)
@click.option(
    "--protocol",
    type=click.Choice(["auto", "mcp", "a2a"], case_sensitive=False),
    default="auto",
    show_default=True,
    help="Remote protocol selection for --url targets",
)
@click.option("--token", "bearer_token", default=None, help="Optional Bearer token for remote --url requests")
@click.option("--timeout", "timeout_s", type=float, default=30.0, show_default=True, help="Request timeout in seconds")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit inspection report as JSON")
def inspect(
    ctx: click.Context,
    url: str | None,
    only_surfaces: tuple[Any, ...],
    protocol: str,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    """Inspect local or remote MCP, A2A, ACP, and chat bot surfaces."""
    if url is not None and command_app_options_provided(ctx):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    selected = _normalize_only_surfaces(only_surfaces)
    if url is not None:
        payload = _inspect_remote(
            url=url,
            selected=selected,
            protocol=protocol.strip().lower(),
            bearer_token=bearer_token,
            timeout_s=timeout_s,
        )
    else:
        payload = _inspect_local(
            ctx=ctx,
            selected=selected,
            bearer_token=bearer_token,
            timeout_s=timeout_s,
        )

    if as_json:
        click.echo(format_json(payload))
        return
    _render_inspection_report(payload)


def _normalize_only_surfaces(raw_only: tuple[Any, ...]) -> tuple[str, ...]:
    flattened: list[str] = []
    for item in raw_only:
        if isinstance(item, tuple):
            flattened.extend(str(sub).lower() for sub in item)
        else:
            flattened.append(str(item).lower())
    return tuple(dict.fromkeys(flattened))


def _inspect_remote(
    *,
    url: str,
    selected: tuple[str, ...],
    protocol: str,
    bearer_token: str | None,
    timeout_s: float,
) -> dict[str, Any]:
    unsupported = [surface for surface in selected if surface in ("bots", "acp")]
    if unsupported:
        msg = f"Remote '--url' inspection does not support surface(s): {', '.join(unsupported)}."
        raise click.UsageError(msg)

    if protocol == "a2a" and selected and "a2a" not in selected:
        msg = "Option '--protocol a2a' conflicts with '--only mcp'."
        raise click.UsageError(msg)
    if protocol == "mcp" and selected and "mcp" not in selected:
        msg = "Option '--protocol mcp' conflicts with '--only a2a'."
        raise click.UsageError(msg)

    targets: tuple[str, ...]
    if protocol == "a2a":
        targets = ("a2a",)
    elif protocol == "mcp":
        targets = ("mcp",)
    elif selected == ("a2a",):
        targets = ("a2a",)
    elif selected == ("mcp",):
        targets = ("mcp",)
    elif set(selected) == {"mcp", "a2a"}:
        targets = tuple(surface for surface in selected if surface in ("mcp", "a2a"))
    else:
        parsed_path = urlparse(url).path or ""
        looks_like_a2a = parsed_path.endswith(".json") or "/.well-known/" in parsed_path
        targets = ("a2a",) if looks_like_a2a else ("mcp",)

    payload: dict[str, Any] = {}
    if "mcp" in targets:
        try:
            payload["mcp"] = run_async(_inspect_mcp_target(url, bearer_token, timeout_s))
        except (MCPClientError, ValueError, OSError) as exc:
            msg = f"MCP inspect failed: {exc}"
            raise click.ClickException(msg) from exc

    if "a2a" in targets:
        card_url = resolve_a2a_card_url(url)
        headers: dict[str, str] = {"Accept": "application/json"}
        if bearer_token:
            headers["Authorization"] = f"Bearer {bearer_token}"
        payload["a2a"] = fetch_remote_json(
            "GET",
            card_url,
            headers=headers,
            timeout_s=timeout_s,
            client_cls=AsyncHttpClient,
            error_prefix="A2A HTTP request failed",
        )
    return payload


def _inspect_local(
    *,
    ctx: click.Context,
    selected: tuple[str, ...],
    bearer_token: str | None,
    timeout_s: float,
) -> dict[str, Any]:
    env = resolve_command_env(ctx)
    requested = selected or _LOCAL_SURFACES
    services = AgentServices.from_app(env.app)
    payload: dict[str, Any] = {}

    if "mcp" in requested:
        mcp_target = find_mcp_target(env.app)
        if mcp_target is not None:
            core, _bindings = mcp_target
            try:
                mcp_payload = run_async(_inspect_mcp_target(core, bearer_token, timeout_s))
            except (MCPClientError, ValueError, OSError) as exc:
                msg = f"MCP inspect failed: {exc}"
                raise click.ClickException(msg) from exc
            mcp_payload["skills"] = collect_mcp_skills(env.app, env.app_path)
            payload["mcp"] = mcp_payload
        elif is_litestar_mcp_app(env.app):
            payload["mcp"] = _inspect_litestar_mcp_app(env.app, env.app_path)

    if "a2a" in requested:
        a2a_service = services.a2a if services is not None else None
        if a2a_service is not None:
            card = a2a_service.resolve_agent_card()
            if card is None:
                if "a2a" in selected:
                    msg = f"Application {env.app_path!r} exposes an A2A service without a configured AgentCard."
                    raise click.ClickException(msg)
            else:
                payload["a2a"] = serialize_struct(card)

    if "acp" in requested:
        acp_service = services.acp if services is not None else None
        if acp_service is not None:
            payload["acp"] = _serialize_acp_service(acp_service)

    if "bots" in requested:
        bots = services.bots if services is not None else ()
        if bots:
            payload["bots"] = [
                {
                    "platform": adapter.platform,
                    "webhook_path": adapter.webhook_path,
                    "auth_mode": adapter_auth_mode(adapter),
                    "dev_loop_supported": adapter_dev_loop_supported(adapter),
                }
                for adapter in bots
            ]

    if selected:
        missing = [surface for surface in selected if surface not in payload]
        if missing:
            msg = f"Application {env.app_path!r} does not expose requested AI surface(s): {', '.join(missing)}."
            raise click.ClickException(msg)
    elif not payload:
        msg = f"Application {env.app_path!r} does not expose any configured AI surfaces (mcp, a2a, acp, bots)."
        raise click.ClickException(msg)

    return payload


def _inspect_litestar_mcp_app(app: Any, app_path: str) -> dict[str, Any]:
    plugin = resolve_litestar_mcp_plugin(app)
    cfg = getattr(plugin, "config", None)
    server_name = str(getattr(cfg, "name", None) or "litestar-mcp")
    tools = collect_mcp_tools(app, app_path)
    resources = collect_mcp_resources(app, app_path)
    skills = collect_mcp_skills(app, app_path)
    prompts = collect_litestar_mcp_prompts(app)
    capabilities: dict[str, Any] = {}
    if tools:
        capabilities["tools"] = {}
    if resources:
        capabilities["resources"] = {}
    if prompts:
        capabilities["prompts"] = {}
    if skills:
        capabilities["skills"] = {}
    return {
        "protocolVersion": "",
        "serverInfo": {"name": server_name},
        "capabilities": capabilities,
        "tools": tools,
        "resources": resources,
        "resourceTemplates": [],
        "prompts": prompts,
        "skills": skills,
    }


def _serialize_acp_service(service: ACPService) -> dict[str, Any]:
    agent_info: dict[str, Any] = {
        "name": service.config.agent_name,
        "version": service.config.agent_version,
    }
    if service.config.agent_title:
        agent_info["title"] = service.config.agent_title
    return {
        "path": service.config.path,
        "agentInfo": agent_info,
        "capabilities": to_json_builtins(service._capabilities_payload()),
        "requireAuthentication": service.config.require_authentication,
        "enableHttpTransport": service.config.enable_http_transport,
        "availableModels": list(service.config.available_models),
        "authMethods": to_json_builtins(service.config.auth_methods),
        "modes": to_json_builtins(service._available_modes()),
        "commands": to_json_builtins(service._available_commands()),
    }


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


def _render_inspection_report(payload: Mapping[str, Any]) -> None:
    sections = list(payload.keys())
    for idx, surface in enumerate(sections):
        if idx > 0:
            click.echo("")
        data = payload[surface]
        if surface == "mcp" and isinstance(data, Mapping):
            _render_mcp_section(data)
        elif surface == "a2a" and isinstance(data, Mapping):
            _render_a2a_section(data)
        elif surface == "acp" and isinstance(data, Mapping):
            _render_acp_section(data)
        elif surface == "bots" and isinstance(data, list):
            _render_bots_section(data)


def _render_mcp_section(payload: Mapping[str, Any]) -> None:
    info = payload.get("serverInfo")
    name = str(info.get("name") or "(unnamed)") if isinstance(info, Mapping) else "(unnamed)"
    version = str(info.get("version") or "") if isinstance(info, Mapping) else ""
    proto = str(payload.get("protocolVersion") or "")
    header = f"MCP: {name} (v{version})" if version else f"MCP: {name}"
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

    skills = payload.get("skills")
    if isinstance(skills, list):
        click.echo(f"Skills ({len(skills)}):")
        for item in skills:
            if isinstance(item, Mapping):
                desc = str(item.get("description") or "").splitlines()[0].strip() if item.get("description") else ""
                click.echo(f"  - {item.get('name')}: {desc}" if desc else f"  - {item.get('name')}")


def _render_a2a_section(card: Mapping[str, Any]) -> None:
    name = str(card.get("name") or "(unnamed)")
    version = str(card.get("version") or "")
    header = f"A2A: {name} (v{version})" if version else f"A2A: {name}"
    click.echo(header)
    description = str(card.get("description") or "").strip()
    if description:
        click.echo(f"Description: {description}")

    interfaces = card.get("supportedInterfaces") or card.get("supported_interfaces") or ()
    if isinstance(interfaces, (list, tuple)) and interfaces:
        click.echo("Interfaces:")
        for iface in interfaces:
            if isinstance(iface, Mapping):
                binding = iface.get("protocolBinding") or iface.get("protocol_binding") or "JSONRPC"
                proto_ver = iface.get("protocolVersion") or iface.get("protocol_version") or "1.0"
                iface_url = iface.get("url") or ""
                click.echo(f"  - {binding} {proto_ver}: {iface_url}")

    skills = card.get("skills") or ()
    if isinstance(skills, (list, tuple)) and skills:
        click.echo("Skills:")
        for skill in skills:
            if isinstance(skill, Mapping):
                sid = str(skill.get("id") or "")
                sname = str(skill.get("name") or sid)
                sdesc = str(skill.get("description") or "").strip()
                line = f"  - {sid} ({sname}): {sdesc}" if sdesc else f"  - {sid} ({sname})"
                click.echo(line)


def _render_acp_section(acp: Mapping[str, Any]) -> None:
    info = acp.get("agentInfo")
    name = str(info.get("name") or "(unnamed)") if isinstance(info, Mapping) else "(unnamed)"
    version = str(info.get("version") or "") if isinstance(info, Mapping) else ""
    header = f"ACP: {name} (v{version})" if version else f"ACP: {name}"
    click.echo(header)
    path = acp.get("path")
    if path:
        click.echo(f"Path: {path}")
    caps = acp.get("capabilities")
    if isinstance(caps, Mapping) and caps:
        click.echo(f"Capabilities: {', '.join(sorted(str(k) for k in caps))}")
    modes = acp.get("modes") or ()
    if isinstance(modes, (list, tuple)) and modes:
        click.echo("Modes:")
        for mode in modes:
            if isinstance(mode, Mapping):
                click.echo(f"  - {mode.get('id')}")
    commands = acp.get("commands") or ()
    if isinstance(commands, (list, tuple)) and commands:
        click.echo("Commands:")
        for cmd in commands:
            if isinstance(cmd, Mapping):
                click.echo(f"  - {cmd.get('name')}: {cmd.get('description')}")


def _render_bots_section(entries: list[Mapping[str, Any]]) -> None:
    table = Table(title="Configured Agent Bots", show_header=True)
    table.add_column("Platform")
    table.add_column("Webhook Route")
    table.add_column("Auth Mode")
    table.add_column("Dev Loop")
    for entry in entries:
        table.add_row(
            str(entry["platform"]),
            str(entry["webhook_path"]),
            str(entry["auth_mode"]),
            "yes" if entry["dev_loop_supported"] else "no",
        )
    console.raw(table)
