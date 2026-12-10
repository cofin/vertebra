"""CLI commands for A2A 1.0 Agent Card discovery and messaging (vtb ai a2a)."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse, urlsplit, urlunsplit
from uuid import uuid4

import anyio
import click
import msgspec

from vertebra.agent.a2a.models import Message, TextPart
from vertebra.agent.a2a.service import A2AService, serialize_struct
from vertebra.agent.services import AgentServices
from vertebra.cli.plugin_registry import (
    VertebraGroup,
    app_options,
    command_app_options_provided,
    resolve_command_env,
)
from vertebra.utils.http_client import AsyncHttpClient, HttpClientError
from vertebra.utils.serializers import decode_json, encode_json_bytes, format_json

__all__ = (
    "a2a",
    "a2a_card",
    "a2a_send",
)


@click.group(cls=VertebraGroup)
def a2a() -> None:
    """Agent-to-Agent (A2A) 1.0 discovery and messaging utilities."""


@a2a.command("card")
@app_options
@click.option("--url", default=None, help="Remote A2A server base URL or direct Agent Card JSON URL")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw Agent Card JSON")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="HTTP request timeout in seconds for --url")
def a2a_card(
    ctx: click.Context,
    url: str | None,
    as_json: bool,
    timeout_s: float,
) -> None:
    """Inspect an A2A 1.0 Agent Card from a local application or remote URL."""
    if url is not None and command_app_options_provided(ctx):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

    if url is not None:
        card_url = _resolve_a2a_card_url(url)
        card_dict = _fetch_remote_json(
            "GET",
            card_url,
            headers={"Accept": "application/json"},
            timeout_s=timeout_s,
        )
    else:
        env = resolve_command_env(ctx)
        services = AgentServices.from_app(env.app)
        service = services.a2a if services is not None else None
        if service is None:
            msg = f"Application {env.app_path!r} does not expose an A2A service."
            raise click.ClickException(msg)
        card = service.resolve_agent_card()
        if card is None:
            msg = f"Application {env.app_path!r} exposes an A2A service without a configured AgentCard."
            raise click.ClickException(msg)
        card_dict = serialize_struct(card)

    if as_json:
        click.echo(format_json(card_dict))
        return
    _render_a2a_card(card_dict)


@a2a.command("send")
@click.argument("message")
@app_options
@click.option("--url", default=None, help="Remote A2A 1.0 JSON-RPC endpoint URL")
@click.option("--tenant", default=None, help="Optional A2A tenant identifier (sent via X-A2A-Tenant)")
@click.option("--token", "bearer_token", default=None, help="Optional Bearer access token for remote calls")
@click.option("--context-id", default=None, help="Optional conversation context identifier")
@click.option("--skill-id", default=None, help="Optional skill identifier attached in message metadata")
@click.option("--json", "as_json", is_flag=True, default=False, help="Emit raw JSON response")
@click.option("--timeout", "timeout_s", type=float, default=30.0, help="HTTP request timeout in seconds for --url")
def a2a_send(
    ctx: click.Context,
    message: str,
    url: str | None,
    tenant: str | None,
    bearer_token: str | None,
    context_id: str | None,
    skill_id: str | None,
    as_json: bool,
    timeout_s: float,
) -> None:
    """Send a text message to a local or remote A2A 1.0 agent via SendMessage."""
    if url is not None and command_app_options_provided(ctx):
        msg = "Options '--url' and '--app'/'--app-dir' are mutually exclusive."
        raise click.UsageError(msg)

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

        envelope = _fetch_remote_json(
            "POST",
            url,
            headers=headers,
            body=encode_json_bytes(rpc_body),
            timeout_s=timeout_s,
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
            task = anyio.run(_send_local_a2a_message, service, a2a_message, tenant or "")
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


def _redact_url(raw: str) -> str:
    parts = urlsplit(raw)
    if not parts.scheme and not parts.netloc:
        return parts.path
    hostname = parts.hostname or ""
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    try:
        port = parts.port
    except ValueError:
        port = None
    netloc = f"{hostname}:{port}" if port is not None else hostname
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


async def _http_json_request(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    client = AsyncHttpClient(follow_redirects=False)
    try:
        response = await client.request(
            method,
            url,
            headers=headers,
            body=body,
            timeout_s=timeout_s,
        )
        response.raise_for_status()
        decoded = decode_json(response.content)
    finally:
        client.close()
    if not isinstance(decoded, dict):
        msg = f"Expected JSON object response from {_redact_url(url)}"
        raise ValueError(msg)
    return decoded


def _fetch_remote_json(
    method: str,
    url: str,
    *,
    headers: dict[str, str],
    body: bytes | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    async def _run() -> dict[str, Any]:
        return await _http_json_request(method, url, headers=headers, body=body, timeout_s=timeout_s)

    try:
        return anyio.run(_run)
    except (HttpClientError, ValueError, msgspec.DecodeError, OSError) as exc:
        msg = f"A2A HTTP request failed ({_redact_url(url)}): {exc}"
        raise click.ClickException(msg) from exc


def _resolve_a2a_card_url(url: str) -> str:
    parsed = urlparse(url)
    path = parsed.path or ""
    if path.endswith(".json") or "/.well-known/" in path:
        return url
    return f"{url.rstrip('/')}/.well-known/agent-card.json"


def _render_a2a_card(card: Mapping[str, Any]) -> None:
    name = str(card.get("name") or "(unnamed)")
    version = str(card.get("version") or "")
    header = f"{name} (v{version})" if version else name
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
