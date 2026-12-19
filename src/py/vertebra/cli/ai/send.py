"""Unified A2A 1.0 and ACP prompt/message sending command (vtb ai send)."""

import shlex
from collections.abc import Mapping
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from uuid import uuid4

import click

from vertebra.agent.a2a.models import Message, TextPart
from vertebra.agent.a2a.service import A2AService, serialize_struct
from vertebra.agent.acp.client import ACPClient
from vertebra.agent.acp.models import ACPSessionUpdate
from vertebra.agent.services import AgentServices
from vertebra.cli.ai._helpers import fetch_remote_json
from vertebra.cli.plugin_registry import app_options, command_app_options_provided, resolve_command_env
from vertebra.utils.concurrency import run_async
from vertebra.utils.http_client import AsyncHttpClient
from vertebra.utils.serializers import encode_json_bytes, format_json, to_json_builtins

__all__ = ("send",)


@click.command("send")
@click.argument("message")
@app_options
@click.option("--url", default=None, help="Remote A2A http(s):// or ACP ws(s):// endpoint URL")
@click.option("--command", default=None, help="Local ACP subprocess command string")
@click.option("--tenant", default=None, help="Optional A2A tenant identifier (sent via X-A2A-Tenant)")
@click.option("--context-id", default=None, help="Optional A2A conversation context identifier")
@click.option("--skill-id", default=None, help="Optional A2A skill identifier attached in message metadata")
@click.option("--cwd", default=None, help="Workspace directory passed to ACP session/new")
@click.option("--token", "bearer_token", default=None, help="Optional Bearer access token for remote calls")
@click.option("--timeout", "timeout_s", type=float, default=30.0, show_default=True, help="Request timeout in seconds")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw JSON response")
def send(
    ctx: click.Context,
    message: str,
    url: str | None,
    command: str | None,
    tenant: str | None,
    context_id: str | None,
    skill_id: str | None,
    cwd: str | None,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    """Send a message to a local or remote A2A agent, or prompt an ACP agent."""
    active_sources = sum(
        bool(flag)
        for flag in (
            command_app_options_provided(ctx),
            url is not None,
            command is not None,
        )
    )
    if active_sources > 1:
        msg = "Options '--url', '--command', and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    is_acp = command is not None or (url is not None and url.strip().lower().startswith(("ws://", "wss://")))
    if is_acp:
        if tenant is not None or context_id is not None or skill_id is not None:
            msg = "Options '--tenant', '--context-id', and '--skill-id' are only supported for A2A targets."
            raise click.UsageError(msg)
        _send_acp(
            message=message,
            url=url,
            command=command,
            cwd=cwd,
            bearer_token=bearer_token,
            timeout_s=timeout_s,
            as_json=as_json,
        )
        return

    if url is not None:
        scheme = urlparse(url.strip()).scheme.lower()
        if scheme not in ("http", "https"):
            msg = f"Unsupported URL scheme in {url!r}; expected http(s):// for A2A or ws(s):// for ACP."
            raise click.UsageError(msg)

    if cwd is not None:
        msg = "Option '--cwd' is only supported for ACP targets."
        raise click.UsageError(msg)

    _send_a2a(
        ctx=ctx,
        message=message,
        url=url,
        tenant=tenant,
        context_id=context_id,
        skill_id=skill_id,
        bearer_token=bearer_token,
        timeout_s=timeout_s,
        as_json=as_json,
    )


def _send_acp(
    *,
    message: str,
    url: str | None,
    command: str | None,
    cwd: str | None,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    resolved_cwd = str(Path(cwd).expanduser().resolve()) if cwd is not None else str(Path.cwd())
    try:
        payload = run_async(
            _run_acp_prompt(
                message=message,
                url=url,
                command=command,
                cwd=resolved_cwd,
                bearer_token=bearer_token,
                timeout_s=timeout_s,
                stream_to_stdout=not as_json,
            )
        )
    except Exception as exc:
        msg = f"ACP send failed: {exc}"
        raise click.ClickException(msg) from exc

    if as_json:
        click.echo(format_json(payload))
    elif payload.get("text"):
        click.echo("")


async def _run_acp_prompt(
    *,
    message: str,
    url: str | None,
    command: str | None,
    cwd: str,
    bearer_token: str | None,
    timeout_s: float,
    stream_to_stdout: bool,
) -> dict[str, Any]:
    client = _build_acp_client(url=url, command=command, bearer_token=bearer_token, timeout_s=timeout_s)
    updates: list[dict[str, Any]] = []
    chunks: list[str] = []

    def on_update(update: ACPSessionUpdate) -> None:
        updates.append(to_json_builtins(update))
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
        prompt_result = await client.prompt(session_id, message, on_update=on_update)
    return {
        "initialize": init_result,
        "sessionId": session_id,
        "result": prompt_result,
        "text": "".join(chunks),
        "updates": updates,
    }


def _build_acp_client(
    *,
    url: str | None,
    command: str | None,
    bearer_token: str | None,
    timeout_s: float,
) -> ACPClient:
    if url is not None:
        return ACPClient.from_websocket(url, bearer_token=bearer_token, timeout_s=timeout_s)
    if command is None:
        msg = "ACP target requires either '--command' or a ws(s):// '--url'."
        raise ValueError(msg)
    argv = tuple(shlex.split(command))
    if not argv:
        msg = "Target command cannot be empty"
        raise ValueError(msg)
    return ACPClient.from_subprocess(argv, timeout_s=timeout_s)


def _send_a2a(
    *,
    ctx: click.Context,
    message: str,
    url: str | None,
    tenant: str | None,
    context_id: str | None,
    skill_id: str | None,
    bearer_token: str | None,
    timeout_s: float,
    as_json: bool,
) -> None:
    if url is not None:
        wire_message: dict[str, Any] = {
            "messageId": str(uuid4()),
            "role": "ROLE_USER",
            "parts": [{"text": message}],
        }
        if context_id:
            wire_message["contextId"] = context_id
        if skill_id:
            wire_message["metadata"] = {"skill_id": skill_id}
        params: dict[str, Any] = {"message": wire_message}
        if tenant:
            params["tenant"] = tenant
        rpc_body = {
            "jsonrpc": "2.0",
            "id": str(uuid4()),
            "method": "SendMessage",
            "params": params,
        }
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "A2A-Version": "1.0",
        }
        if tenant:
            headers["X-A2A-Tenant"] = tenant
        if bearer_token:
            headers["Authorization"] = f"Bearer {bearer_token}"

        envelope = fetch_remote_json(
            "POST",
            url,
            headers=headers,
            body=encode_json_bytes(rpc_body),
            timeout_s=timeout_s,
            client_cls=AsyncHttpClient,
            error_prefix="A2A HTTP request failed",
        )
        error_obj = envelope.get("error")
        if error_obj is not None:
            err_msg = str(error_obj.get("message") or error_obj) if isinstance(error_obj, Mapping) else str(error_obj)
            msg = f"A2A JSON-RPC error: {err_msg}"
            raise click.ClickException(msg)
        raw_result = envelope.get("result")
        payload: dict[str, Any] = dict(raw_result) if isinstance(raw_result, Mapping) else envelope
    else:
        env = resolve_command_env(ctx)
        services = AgentServices.from_app(env.app)
        service = services.a2a if services is not None else None
        if service is None:
            msg = f"Application {env.app_path!r} does not expose an A2A service."
            raise click.ClickException(msg)
        a2a_message = Message(
            message_id=str(uuid4()),
            role="user",
            parts=(TextPart(text=message),),
            context_id=context_id,
            metadata={"skill_id": skill_id} if skill_id else None,
        )
        try:
            task = run_async(_send_local_a2a_message(service, a2a_message, tenant or ""))
        except Exception as exc:
            msg = f"A2A SendMessage failed: {exc}"
            raise click.ClickException(msg) from exc
        payload = serialize_struct(task)

    if as_json:
        click.echo(format_json(payload))
        return
    _render_a2a_send_result(payload)


async def _send_local_a2a_message(service: A2AService, message: Message, tenant: str) -> Any:
    return await service.send_message(message, tenant=tenant)


def _extract_text_parts(parts: Any) -> list[str]:
    if not isinstance(parts, (list, tuple)):
        return []
    return [
        part["text"]
        for part in parts
        if isinstance(part, Mapping) and isinstance(part.get("text"), str) and part["text"]
    ]


def _render_a2a_send_result(payload: Mapping[str, Any]) -> None:
    if isinstance(payload.get("task"), Mapping):
        task_obj: Mapping[str, Any] = payload["task"]
    elif isinstance(payload.get("message"), Mapping) and "status" not in payload:
        direct_texts = _extract_text_parts(payload["message"].get("parts"))
        click.echo("\n".join(direct_texts) if direct_texts else format_json(dict(payload)))
        return
    else:
        task_obj = payload

    task_id = task_obj.get("id") or task_obj.get("taskId") or task_obj.get("task_id") or ""
    status_obj = task_obj.get("status")
    state = ""
    status_texts: list[str] = []
    if isinstance(status_obj, Mapping):
        state = str(status_obj.get("state") or "")
        status_msg = status_obj.get("message")
        if isinstance(status_msg, Mapping):
            status_texts = _extract_text_parts(status_msg.get("parts"))

    if task_id or state:
        summary = f"Task {task_id}: {state}" if task_id else f"Status: {state}"
        click.echo(summary)

    for line in status_texts:
        click.echo(line)

    artifacts = task_obj.get("artifacts") or ()
    if isinstance(artifacts, (list, tuple)):
        for artifact in artifacts:
            if not isinstance(artifact, Mapping):
                continue
            artifact_texts = _extract_text_parts(artifact.get("parts"))
            for text in artifact_texts:
                click.echo(text)
