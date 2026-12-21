"""Shared HTTP client, header, replay timestamp, task, and webhook helpers for bot adapters."""

import asyncio
import inspect
from collections.abc import Mapping
from typing import Any

from vertebra.agent.bots.types import BotWebhookResponse
from vertebra.utils.concurrency import shield_cleanup
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "cancel_background_tasks",
    "check_replay_timestamp",
    "close_http_client",
    "close_websocket",
    "drain_background_tasks",
    "header_value",
    "json_webhook_response",
    "validate_no_redirect_client",
)


def header_value(headers: Mapping[str, str], target: str) -> str | None:
    """Return the first header value matching ``target`` case-insensitively."""
    lowered = target.lower()
    for key, value in headers.items():
        if key.lower() == lowered:
            return value
    return None


def json_webhook_response(payload: Mapping[str, Any], *, status_code: int = 200) -> BotWebhookResponse:
    """Serialize ``payload`` into a JSON ``BotWebhookResponse`` with ``status_code``."""
    return BotWebhookResponse(
        status_code=status_code,
        headers={"content-type": "application/json"},
        body=encode_json_bytes(payload),
    )


def validate_no_redirect_client(client: AsyncHttpClient | AsyncHttpRequester | None, adapter_name: str) -> None:
    """Reject HTTP clients configured to follow redirects."""
    if client is not None and (
        (isinstance(client, AsyncHttpClient) and client.follow_redirects)
        or getattr(client, "follow_redirects", False) is True
    ):
        msg = f"{adapter_name} requires an HTTP client with follow_redirects=False"
        raise ValueError(msg)


def check_replay_timestamp(timestamp_raw: str | None, *, now: float, tolerance_s: float) -> bool:
    """Validate an ASCII integer UNIX timestamp against a replay tolerance window."""
    if not timestamp_raw or len(timestamp_raw) > 20 or not timestamp_raw.isascii() or not timestamp_raw.isdigit():
        return False
    try:
        timestamp_int = int(timestamp_raw)
    except ValueError:
        return False
    return abs(now - timestamp_int) <= tolerance_s


async def drain_background_tasks(tasks: set[asyncio.Task[None]]) -> None:
    """Await all currently scheduled background tasks."""
    while tasks:
        pending = tuple(tasks)
        await asyncio.gather(*pending, return_exceptions=True)


async def cancel_background_tasks(tasks: set[asyncio.Task[None]]) -> None:
    """Cancel and shield-drain all tracked background tasks."""
    pending = tuple(tasks)
    for task in pending:
        if not task.done():
            task.cancel()
    if pending:
        await shield_cleanup(asyncio.gather(*pending, return_exceptions=True))
    tasks.clear()


def close_http_client(client: AsyncHttpClient | AsyncHttpRequester | None) -> None:
    """Close an owned HTTP client when it exposes ``close()``."""
    if client is None:
        return
    if isinstance(client, AsyncHttpClient):
        client.close()
        return
    close_fn = getattr(client, "close", None)
    if callable(close_fn):
        close_fn()


async def close_websocket(ws: Any) -> None:
    """Close a WebSocket transport via ``aclose()`` or ``close()``."""
    for attr in ("aclose", "close"):
        fn = getattr(ws, attr, None)
        if callable(fn):
            result = fn()
            if inspect.isawaitable(result):
                await result
            return
