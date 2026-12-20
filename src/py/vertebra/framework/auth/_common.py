"""Validation, loop-safe locking, audit events, and canonical encodings shared by auth modules."""

import asyncio
import base64
import binascii
import inspect
import threading
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any, Final, TypeGuard
from weakref import WeakKeyDictionary

import msgspec

from vertebra.framework.security.events import SecurityEvent, SecurityEventSink, emit_security_event
from vertebra.utils.validation import FrozenDict

ASCII_CONTROL_LIMIT: Final = 0x20
ASCII_DELETE: Final = 0x7F
MAX_SECURITY_EPOCH: Final = (1 << 63) - 1
BASE64URL_CHARS: Final = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def new_event_id() -> str:
    """Return a fresh hexadecimal identifier for security events or tokens."""
    return uuid.uuid4().hex


def aware_utc(value: datetime) -> datetime:
    """Normalize an aware timestamp to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be a timezone-aware datetime")
    return value.astimezone(UTC)


def set_utc_field(obj: Any, field_name: str, value: datetime | None) -> None:
    """Normalize an optional datetime field on a frozen msgspec struct to UTC."""
    if value is not None:
        utc_val = aware_utc(value)
        if utc_val is not value:
            msgspec.structs.force_setattr(obj, field_name, utc_val)


def is_strict_text(value: object) -> TypeGuard[str]:
    """Require nonempty text without surrounding whitespace or ASCII controls."""
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and all(ord(ch) >= ASCII_CONTROL_LIMIT and ord(ch) != ASCII_DELETE for ch in value)
    )


def is_strict_claim_text(value: object) -> TypeGuard[str]:
    """Require nonempty control-free text without any whitespace characters."""
    return is_strict_text(value) and not any(ch.isspace() for ch in value)


def valid_security_epoch(value: object) -> TypeGuard[int]:
    """Require a nonnegative signed 64-bit integer, excluding booleans."""
    return type(value) is int and 0 <= value <= MAX_SECURITY_EPOCH


def encode_b64url(data: bytes) -> str:
    """Encode unpadded URL-safe base64."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def decode_b64url(
    value: object,
    *,
    expected_bytes: int | None = None,
    expected_chars: int | None = None,
    max_length: int | None = None,
) -> bytes | None:
    """Accept only canonical unpadded URL-safe base64 matching optional size bounds."""
    if type(value) is not str or not value:
        return None
    if expected_chars is not None and len(value) != expected_chars:
        return None
    if max_length is not None and len(value) > max_length:
        return None
    if not BASE64URL_CHARS.issuperset(value):
        return None
    try:
        decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except (binascii.Error, ValueError):
        return None
    if expected_bytes is not None and len(decoded) != expected_bytes:
        return None
    return decoded if encode_b64url(decoded) == value else None


async def maybe_await(value: Any) -> Any:
    """Await ``value`` if it is awaitable, otherwise return it directly."""
    return await value if inspect.isawaitable(value) else value


async def emit_auth_event(
    sink: SecurityEventSink | None,
    *,
    event_id: str,
    occurred_at: datetime,
    operation: str,
    outcome: str,
    mechanism: str,
    account_id: str | None = None,
    session_id: str | None = None,
    correlation: Mapping[str, Any] | None = None,
) -> None:
    """Emit a normalized ``SecurityEvent`` to ``sink``."""
    event = SecurityEvent(
        event_id=event_id,
        occurred_at=occurred_at,
        operation=operation,
        outcome=outcome,
        account_id=account_id,
        session_id=session_id,
        mechanism=mechanism,
        correlation=FrozenDict.from_mapping(correlation) if correlation is not None else FrozenDict(),
    )
    await emit_security_event(sink, event)


def get_loop_lock(
    locks: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock],
    guard: threading.Lock,
) -> asyncio.Lock:
    """Return an ``asyncio.Lock`` bound to the current running event loop."""
    loop = asyncio.get_running_loop()
    lock = locks.get(loop)
    if lock is None:
        with guard:
            lock = locks.get(loop)
            if lock is None:
                lock = asyncio.Lock()
                locks[loop] = lock
    return lock
