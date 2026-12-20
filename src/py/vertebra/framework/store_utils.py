"""Shared internal helpers for SQL-backed key-value store implementations."""

import inspect
import math
import sys
from datetime import UTC, datetime, timedelta
from typing import Any

from vertebra.utils.module_loader import import_optional

__all__ = (
    "calculate_expires_at",
    "coerce_bytes",
    "ensure_utc",
    "maybe_await",
    "register_with_litestar_store",
    "validate_ttl_seconds",
    "value_to_bytes",
)

_REGISTERED_LITESTAR_STORES: set[type[Any]] = set()


def validate_ttl_seconds(
    duration: int | float | timedelta,
    *,
    param_name: str = "expires_in",
) -> float:
    """Validate a positive TTL duration and return its length in seconds."""
    if isinstance(duration, bool):
        msg = f"{param_name} must be a positive duration"
        raise ValueError(msg)
    seconds = duration.total_seconds() if isinstance(duration, timedelta) else float(duration)
    if not math.isfinite(seconds) or seconds <= 0:
        msg = f"{param_name} must be a positive duration"
        raise ValueError(msg)
    return seconds


def calculate_expires_at(
    expires_in: int | float | timedelta | None,
    now: datetime | None = None,
    *,
    param_name: str = "expires_in",
) -> datetime | None:
    """Compute a UTC expiration timestamp from a positive TTL duration."""
    if expires_in is None:
        return None
    seconds = validate_ttl_seconds(expires_in, param_name=param_name)
    base = datetime.now(UTC) if now is None else now
    return base + timedelta(seconds=seconds)


def value_to_bytes(value: str | bytes) -> bytes:
    """Encode string or bytes-like input values to UTF-8 ``bytes``."""
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)


def coerce_bytes(value: Any) -> bytes:
    """Coerce a database binary value to ``bytes``."""
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    return bytes(value)


def ensure_utc(value: Any) -> datetime | None:
    """Normalize a database datetime, epoch timestamp, or ISO string to timezone-aware UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return datetime.fromtimestamp(float(value), tz=UTC)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


async def maybe_await(value: Any) -> Any:
    """Await ``value`` if it is awaitable, otherwise return it directly."""
    return await value if inspect.isawaitable(value) else value


def register_with_litestar_store(store_cls: type[Any]) -> bool:
    """Register ``store_cls`` with ``litestar.stores.base.Store`` only when Litestar is already loaded."""
    if store_cls in _REGISTERED_LITESTAR_STORES or "litestar" not in sys.modules:
        return store_cls in _REGISTERED_LITESTAR_STORES
    base_mod = import_optional("litestar.stores.base")
    if base_mod is not None:
        register_fn = getattr(base_mod.Store, "register", None)
        if callable(register_fn):
            register_fn(store_cls)
            _REGISTERED_LITESTAR_STORES.add(store_cls)
            return True
    return False
