"""Shared HTTP client, header, replay timestamp, task, and webhook helpers for bot adapters."""

import asyncio
import inspect
from collections.abc import Mapping
from typing import Any

from vertebra.agent.bots.types import BotWebhookResponse
from vertebra.agent.core.http import close_http_client, validate_no_redirect_client
from vertebra.utils.concurrency import shield_cleanup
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


async def close_websocket(ws: Any) -> None:
    """Close a WebSocket transport via ``aclose()`` or ``close()``."""
    for attr in ("aclose", "close"):
        fn = getattr(ws, attr, None)
        if callable(fn):
            result = fn()
            if inspect.isawaitable(result):
                await result
            return
