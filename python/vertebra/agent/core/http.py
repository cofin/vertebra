"""Shared no-redirect HTTP transport, retry status, header, and error helpers for agent modules."""

import contextlib
import functools
import math
from collections.abc import Mapping
from typing import Any

import msgspec

from vertebra.agent.core.validation import require_positive_finite
from vertebra.utils.http_client import AsyncHttpClient, AsyncHttpRequester
from vertebra.utils.serializers import decode_json

__all__ = (
    "RETRYABLE_PROVIDER_STATUS_CODES",
    "RETRYABLE_STATUS_CODES",
    "close_http_client",
    "extract_error_fields",
    "json_headers",
    "match_etag",
    "open_no_redirect_client",
    "parse_accept_header",
    "parse_retry_after",
    "validate_no_redirect_client",
    "validate_optional_timeout",
)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504, 529})
"""HTTP status codes considered retryable across classifiers and model provider failover."""

RETRYABLE_PROVIDER_STATUS_CODES: frozenset[int] = frozenset({408, *RETRYABLE_STATUS_CODES})
"""HTTP status codes considered retryable across native model provider adapters, including 408."""


def validate_optional_timeout(timeout_s: object) -> float | None:
    """Validate an optional positive finite timeout value in seconds."""
    if timeout_s is None:
        return None
    return require_positive_finite(timeout_s, "timeout_s")


def validate_no_redirect_client(client: AsyncHttpClient | AsyncHttpRequester | None, adapter_name: str) -> None:
    """Reject HTTP clients configured to follow redirects."""
    if client is not None and (
        (isinstance(client, AsyncHttpClient) and client.follow_redirects)
        or getattr(client, "follow_redirects", False) is True
    ):
        msg = f"{adapter_name} requires an HTTP client with follow_redirects=False"
        raise ValueError(msg)


def open_no_redirect_client(timeout_s: float | None = None) -> AsyncHttpClient:
    """Construct an owned ``AsyncHttpClient`` with redirects disabled."""
    if timeout_s is None:
        return AsyncHttpClient(follow_redirects=False)
    return AsyncHttpClient(follow_redirects=False, timeout_s=timeout_s)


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


def json_headers(headers: Mapping[str, str]) -> dict[str, str]:
    """Return request headers with ``Content-Type: application/json`` as the default."""
    return {"Content-Type": "application/json", **headers}


def match_etag(if_none_match: str | None, current_etag: str) -> bool:
    """Compare an ``If-None-Match`` header against ``current_etag`` using weak comparison."""
    if not if_none_match:
        return False
    normalized_current = current_etag.strip().removeprefix("W/").removeprefix("w/").strip('"')
    for raw_token in if_none_match.split(","):
        token = raw_token.strip()
        if not token:
            continue
        if token == "*":
            return True
        if token.removeprefix("W/").removeprefix("w/").strip('"') == normalized_current:
            return True
    return False


@functools.lru_cache(maxsize=64)
def parse_accept_header(accept_header: str | None) -> tuple[str, ...]:
    """Return media types admitted by an ``Accept`` header in order, excluding ``q=0`` entries."""
    if not accept_header:
        return ()
    accepted: list[str] = []
    for raw_part in accept_header.split(","):
        part = raw_part.strip()
        if not part:
            continue
        segments = [seg.strip().lower() for seg in part.split(";")]
        media_type = segments[0]
        if not media_type:
            continue
        excluded = False
        for param in segments[1:]:
            if param.startswith("q="):
                with contextlib.suppress(ValueError):
                    if float(param[2:]) <= 0.0:
                        excluded = True
        if not excluded:
            accepted.append(media_type)
    return tuple(accepted)


def parse_retry_after(header_value: str | None, *, max_delay_s: float) -> float | None:
    """Parse a numeric ``Retry-After`` header capped at ``max_delay_s`` seconds."""
    if header_value is None:
        return None
    stripped = header_value.strip()
    if not stripped:
        return None
    try:
        parsed = float(stripped)
    except ValueError:
        return None
    if math.isfinite(parsed) and parsed >= 0.0:
        return min(max_delay_s, parsed)
    return None


def extract_error_fields(content: bytes) -> tuple[Any, Any]:
    """Extract raw ``(message, code)`` values from a JSON error response body."""
    if not content:
        return None, None
    try:
        decoded = decode_json(content)
    except (msgspec.DecodeError, ValueError, TypeError):
        return None, None
    if not isinstance(decoded, Mapping):
        return None, None
    error_obj = decoded.get("error")
    if isinstance(error_obj, Mapping):
        return error_obj.get("message"), error_obj.get("code")
    if isinstance(error_obj, str):
        return error_obj, decoded.get("code")
    return decoded.get("message"), decoded.get("code")
