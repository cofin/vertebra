"""Consolidated ``vtb ai`` CLI group for inspecting, calling, sending, bridging, installing, exporting, and managing models."""

import os
import shlex
import sys
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any, Literal, TextIO, cast
from urllib.parse import urlsplit

import click
import msgspec

from vertebra.agent.aistudio.exporter import AIStudioRuntime, export_aistudio_app
from vertebra.agent.mcp.client import CallToolResult, MCPClient, MCPClientError, validate_mcp_server_url
from vertebra.agent.mcp.server import MCPServer
from vertebra.agent.mcp.service import MCPCore
from vertebra.agent.mcp.skills import SkillCatalog, export_skill_zips
from vertebra.agent.mcp.stdio_bridge import run_stdio_http_bridge
from vertebra.agent.services import AgentServices
from vertebra.agent.stdio import is_acp_initialize_frame
from vertebra.cli.ai._helpers import (
    _state_attr,
    adapter_dev_loop_supported,
    collect_mcp_tools,
    find_mcp_target,
    flatten_exception_leaves,
    remote_options,
    resolve_mcp_target,
    run_bot_dev_loops,
    validate_exclusive_ai_sources,
    verify_bot_adapters,
)
from vertebra.cli.ai.inspect import inspect
from vertebra.cli.ai.models import (
    ModelBundleManifest,
    ModelFileEntry,
    list_models,
    models,
    pull_model,
    stage_model,
    warm_model,
)
from vertebra.cli.ai.send import send
from vertebra.cli.launch import write_text_atomic
from vertebra.cli.plugin_registry import (
    VertebraEnv,
    VertebraGroup,
    app_options,
    command_app_options_provided,
    resolve_cli_app_path,
    resolve_command_env,
)
from vertebra.utils.concurrency import run_async
from vertebra.utils.module_loader import import_optional
from vertebra.utils.serializers import decode_json, format_json

__all__ = (
    "ModelBundleManifest",
    "ModelFileEntry",
    "adapter_dev_loop_supported",
    "ai",
    "bridge",
    "call",
    "collect_mcp_tools",
    "export",
    "find_mcp_target",
    "flatten_exception_leaves",
    "inspect",
    "install",
    "list_models",
    "models",
    "pull_model",
    "run_bot_dev_loops",
    "run_stdio_bridge",
    "send",
    "stage_model",
    "verify_bot_adapters",
    "warm_model",
)

type _InstallHost = Literal["claude", "cursor", "gemini", "vscode"]


@click.group(cls=VertebraGroup)
def ai() -> None:
    """AI surface inspection, tool calling, agent messaging, stdio bridging, host install, export, and models."""


@click.command("call")
@click.argument("tool_name")
@app_options
@remote_options(
    url_help="Remote MCP Streamable HTTP endpoint URL",
    token_help="Optional Bearer token for remote --url requests",
    timeout_help="Request timeout in seconds",
    show_timeout_default=True,
    json_help="Emit raw MCP tool result as JSON",
)
@click.option("--args", "raw_args", default=None, help="JSON object of arguments passed to the tool")
def call(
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
        service, _bindings = resolve_mcp_target(env.app, env.app_path)
        target = service

    try:
        result = run_async(_call_mcp_tool_target(target, tool_name, arguments, bearer_token, timeout_s))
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


@click.command("bridge")
@click.argument("url")
@click.option("--audience", default=None, help="Target OIDC audience URL for AsyncGcpIdTokenCache")
@remote_options(
    token_help="Bearer / OAuth2 / OIDC access token",
    timeout_help="Per-request timeout in seconds",
    show_timeout_default=False,
)
def bridge(url: str, bearer_token: str | None, audience: str | None, timeout_s: float) -> None:
    """Bridge newline-delimited JSON-RPC 2.0 stdio to a remote MCP HTTP/SSE or ACP WebSocket URL."""
    if bearer_token is not None and audience is not None:
        msg = "Options '--token' and '--audience' are mutually exclusive."
        raise click.UsageError(msg)
    exit_code = run_stdio_bridge(
        url=url,
        bearer_token=bearer_token,
        audience=audience,
        timeout_s=timeout_s,
    )
    if exit_code != 0:
        sys.exit(exit_code)


def run_stdio_bridge(
    *,
    url: str,
    bearer_token: str | None = None,
    audience: str | None = None,
    timeout_s: float = 30.0,
    max_message_bytes: int = 4_194_304,
    stdin: TextIO | None = None,
    stdout: TextIO | Callable[[bytes], Awaitable[None]] | None = None,
    transport: Any = None,
) -> int:
    """Inspect the first JSON-RPC line from stdin and forward the stream to MCP or ACP."""
    in_stream = stdin if stdin is not None else sys.stdin
    first_line = _read_first_non_empty_text_line(in_stream)
    if first_line is None:
        return 0

    prefixed = _PrefixedTextStream(first_line, in_stream)
    if is_acp_initialize_frame(first_line.encode("utf-8")):
        acp_bridge = import_optional("vertebra.agent.acp.stdio_bridge")
        if acp_bridge is None:
            msg = "ACP stdio bridge is unavailable."
            raise click.ClickException(msg)
        return int(
            acp_bridge.run_acp_stdio_bridge(
                url=url,
                bearer_token=bearer_token,
                audience=audience,
                timeout_s=timeout_s,
                max_message_bytes=max_message_bytes,
                stdin=prefixed,
                stdout=stdout,
                transport=transport,
            )
        )

    kwargs: dict[str, Any] = {
        "url": url,
        "bearer_token": bearer_token,
        "timeout_s": timeout_s,
        "max_message_bytes": max_message_bytes,
        "stdin": prefixed,
        "stdout": stdout,
        "transport": transport,
    }
    if audience is not None:
        kwargs["audience"] = audience
    return run_stdio_http_bridge(**kwargs)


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
    host_key = cast("_InstallHost", host.lower())
    validate_exclusive_ai_sources(
        ctx,
        has_app_opt=command_app_options_provided(ctx),
        url=url,
        command=command,
    )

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

    write_text_atomic(target_path, rendered + "\n")
    click.echo(f"Installed MCP server {entry_name!r} for {host_key} in {target_path}")


@click.command("export")
@click.argument("app_target", metavar="[APP]", required=False, default=None)
@app_options
@click.option(
    "--target",
    type=click.Choice(["aistudio", "skills"], case_sensitive=False),
    default="aistudio",
    show_default=True,
    help="Target external AI build platform",
)
@click.option(
    "--exclude-skill",
    "exclude_skills",
    multiple=True,
    default=(),
    help="Skill name to exclude when using --target skills (repeatable).",
)
@click.option(
    "--runtime",
    type=click.Choice(("python", "web"), case_sensitive=False),
    default="web",
    show_default=True,
    help="Target Google AI Studio Build runtime (python for Python 3.12+, web for Node 22 + React + Vite)",
)
@click.option(
    "--out",
    "output_path",
    type=click.Path(path_type=Path),
    required=True,
    help="Destination directory path or .zip archive path",
)
@click.option(
    "--mocks/--no-mocks",
    "include_mocks",
    default=True,
    show_default=True,
    help="Include deterministic JSON Schema-derived tool mock fixtures",
)
@click.option(
    "--force",
    is_flag=True,
    default=False,
    help="Allow writing into an existing non-empty directory or overwriting an existing .zip archive",
)
@click.option(
    "--name",
    "app_name",
    default=None,
    help="Override the exported application display name",
)
@click.option(
    "--description",
    default=None,
    help="Override the exported application description",
)
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Emit export summary as JSON",
)
def export(
    ctx: click.Context,
    app_target: str | None,
    target: str,
    exclude_skills: tuple[str, ...],
    runtime: str,
    output_path: Path,
    include_mocks: bool,
    force: bool,
    app_name: str | None,
    description: str | None,
    as_json: bool,
) -> None:
    """Export a Vertebra application as a turnkey external workspace bundle."""
    if app_target is not None and command_app_options_provided(ctx):
        msg = "Pass either positional APP or '--app'/'--app-dir', not both."
        raise click.UsageError(msg)

    normalized_target = target.lower()
    if exclude_skills and normalized_target != "skills":
        msg = "--exclude-skill is only supported with --target skills."
        raise click.UsageError(msg)

    if normalized_target == "skills":
        if output_path.suffix.lower() == ".zip":
            msg = "--target skills writes one <name>.zip per skill into a directory; pass a directory path to --out."
            raise click.UsageError(msg)
        env = VertebraEnv.from_env(app_target) if app_target is not None else resolve_command_env(ctx)
        catalog = _resolve_skill_catalog(env.app)
        if catalog is None:
            msg = "No MCP SkillCatalog is configured on this application."
            raise click.ClickException(msg)
        try:
            skill_result = export_skill_zips(
                catalog,
                output_path,
                exclude_skills=exclude_skills,
                force=force,
            )
        except (FileExistsError, ValueError) as exc:
            raise click.ClickException(str(exc)) from exc
        if as_json:
            click.echo(format_json(skill_result.to_dict()))
            return
        click.echo(f"Exported {len(skill_result.skills)} skill archive(s) to {skill_result.output_dir}")
        return

    env = VertebraEnv.from_env(app_target) if app_target is not None else resolve_command_env(ctx)
    resolved_runtime = cast("AIStudioRuntime", runtime.lower())

    try:
        result = export_aistudio_app(
            env.app,
            output_path,
            runtime=resolved_runtime,
            include_mocks=include_mocks,
            force=force,
            app_name=app_name,
            description=description,
        )
    except (FileExistsError, ValueError) as exc:
        raise click.ClickException(str(exc)) from exc

    if as_json:
        click.echo(format_json(result.to_dict()))
        return

    click.echo(
        f"Exported AI Studio ({result.runtime}) {result.format} to {result.output_path} "
        f"({len(result.files)} files, {result.tool_count} tools)"
    )


def _read_first_non_empty_text_line(stream: TextIO) -> str | None:
    while True:
        raw = stream.readline()
        if not raw:
            return None
        if raw.strip():
            return raw if raw.endswith("\n") else f"{raw}\n"


class _PrefixedTextStream:
    """Text stream wrapper that replays one already-read line before delegating to ``underlying``."""

    def __init__(self, first_line: str, underlying: TextIO) -> None:
        self._first_line: str | None = first_line
        self._underlying = underlying

    def readline(self, limit: int = -1) -> str:
        if self._first_line is not None:
            line = self._first_line
            self._first_line = None
            return line
        return self._underlying.readline(limit)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._underlying, name)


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


def _resolve_skill_catalog(app: object) -> SkillCatalog | None:
    if isinstance(app, SkillCatalog):
        return app
    target = find_mcp_target(app)
    if target is not None and target[0].skill_catalog is not None:
        return target[0].skill_catalog
    candidate = _state_attr(app, "skill_catalog")
    if isinstance(candidate, SkillCatalog):
        return candidate
    return None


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


ai.add_command(inspect)
ai.add_command(call)
ai.add_command(send)
ai.add_command(bridge)
ai.add_command(install)
ai.add_command(export)
ai.add_command(models)
