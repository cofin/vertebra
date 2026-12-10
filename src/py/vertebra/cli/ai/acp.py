"""CLI commands for connecting to local or remote ACP agents (vtb ai acp)."""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Any

import anyio
import click

from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.models import ACPSessionUpdate
from vertebra.cli.plugin_registry import VertebraGroup
from vertebra.utils.serializers import decode_json, encode_json_bytes, format_json

__all__ = (
    "acp",
    "acp_connect",
)


@click.group(cls=VertebraGroup)
def acp() -> None:
    """Agent Client Protocol (ACP) client utilities."""


@acp.command("connect")
@click.argument("target")
@click.option("--prompt", "prompt_text", required=True, help="Prompt text to send to the ACP agent")
@click.option(
    "--cwd",
    type=click.Path(file_okay=False, dir_okay=True),
    default=".",
    show_default=True,
    help="Workspace directory passed to session/new",
)
@click.option("--token", "bearer_token", default=None, help="Optional Bearer token for ws:// or wss:// targets")
@click.option("--timeout", "timeout_s", type=float, default=300.0, help="Per-request timeout in seconds")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit streamed updates and final result as JSON")
def acp_connect(
    target: str,
    prompt_text: str,
    cwd: str,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    """Connect to a local subprocess command or remote ws(s):// ACP endpoint and run one prompt."""
    resolved_cwd = str(Path(cwd).expanduser().resolve())
    try:
        payload = anyio.run(
            lambda: _run_connect_prompt(
                target=target,
                prompt_text=prompt_text,
                cwd=resolved_cwd,
                bearer_token=bearer_token,
                timeout_s=timeout_s,
                stream_to_stdout=not as_json,
            )
        )
    except Exception as exc:
        msg = f"ACP connect failed: {exc}"
        raise click.ClickException(msg) from exc

    if as_json:
        click.echo(format_json(payload))
    elif payload.get("text"):
        click.echo("")


async def _run_connect_prompt(
    *,
    target: str,
    prompt_text: str,
    cwd: str,
    bearer_token: str | None,
    timeout_s: float,
    stream_to_stdout: bool,
) -> dict[str, Any]:
    client = _build_client(target, bearer_token=bearer_token, timeout_s=timeout_s)
    updates: list[dict[str, Any]] = []
    chunks: list[str] = []

    def on_update(update: ACPSessionUpdate) -> None:
        updates.append(decode_json(encode_json_bytes(update)))
        if (
            update.session_update == "agent_message_chunk"
            and update.content is not None
            and not isinstance(update.content, tuple)
            and update.content.text
        ):
            chunks.append(update.content.text)
            if stream_to_stdout:
                click.echo(update.content.text, nl=False)

    async with client:
        init_result = await client.initialize()
        session = await client.new_session(cwd)
        session_id = str(session["sessionId"])
        prompt_result = await client.prompt(session_id, prompt_text, on_update=on_update)
    return {
        "initialize": init_result,
        "sessionId": session_id,
        "result": prompt_result,
        "text": "".join(chunks),
        "updates": updates,
    }


def _build_client(target: str, *, bearer_token: str | None, timeout_s: float) -> ACPClient:
    lowered = target.strip().lower()
    if lowered.startswith(("ws://", "wss://")):
        return ACPClient.from_websocket(target, bearer_token=bearer_token, timeout_s=timeout_s)
    argv = tuple(shlex.split(target))
    if not argv:
        msg = "Target command cannot be empty"
        raise ValueError(msg)
    return ACPClient.from_subprocess(argv, timeout_s=timeout_s)
