"""CLI command for invoking local or remote MCP tools (vtb ai call)."""

from typing import Any

import click
import msgspec

from vertebra.agent.mcp.client import CallToolResult, MCPClient, MCPClientError
from vertebra.cli.ai._helpers import resolve_mcp_target
from vertebra.cli.plugin_registry import app_options, command_app_options_provided, resolve_command_env
from vertebra.utils.concurrency import run_async
from vertebra.utils.serializers import decode_json, format_json

__all__ = ("call",)


@click.command("call")
@click.argument("tool_name")
@app_options
@click.option("--url", default=None, help="Remote MCP Streamable HTTP endpoint URL")
@click.option("--args", "raw_args", default=None, help="JSON object of arguments passed to the tool")
@click.option("--token", "bearer_token", default=None, help="Optional Bearer token for remote --url requests")
@click.option("--timeout", "timeout_s", type=float, default=30.0, show_default=True, help="Request timeout in seconds")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw MCP tool result as JSON")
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
