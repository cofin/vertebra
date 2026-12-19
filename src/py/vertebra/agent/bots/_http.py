"""Shared HTTP header lookup and JSON webhook response helpers for bot adapters."""

from collections.abc import Mapping
from typing import Any

from vertebra.agent.bots.types import BotWebhookResponse
from vertebra.utils.serializers import encode_json_bytes

__all__ = (
    "header_value",
    "json_webhook_response",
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
