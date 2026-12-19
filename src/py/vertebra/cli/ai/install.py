"""Host MCP server registration command (vtb ai install)."""

import os
import shlex
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import click
import msgspec

from vertebra.agent.mcp.client import validate_mcp_server_url
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.services import AgentServices
from vertebra.cli.plugin_registry import (
    app_options,
    command_app_options_provided,
    resolve_cli_app_path,
    resolve_command_env,
)
from vertebra.utils.serializers import decode_json, format_json

__all__ = ("install",)

type _InstallHost = Literal["claude", "cursor", "gemini", "vscode"]


@click.command("install")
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
def install(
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
