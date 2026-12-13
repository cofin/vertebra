"""Validation and canonical encodings shared by account and token implementations."""

import base64
import binascii
from datetime import UTC, datetime
from typing import Final, TypeGuard

ASCII_CONTROL_LIMIT: Final = 0x20
ASCII_DELETE: Final = 0x7F
MAX_SECURITY_EPOCH: Final = (1 << 63) - 1
BASE64URL_CHARS: Final = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_")


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(UTC)


def aware_utc(value: datetime) -> datetime:
    """Normalize an aware timestamp to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timestamp must be a timezone-aware datetime")
    return value.astimezone(UTC)


def is_strict_text(value: object) -> TypeGuard[str]:
    """Require nonempty text without surrounding whitespace or ASCII controls."""
    return (
        type(value) is str
        and bool(value)
        and value == value.strip()
        and all(ord(ch) >= ASCII_CONTROL_LIMIT and ord(ch) != ASCII_DELETE for ch in value)
    )


def valid_security_epoch(value: object) -> TypeGuard[int]:
    """Require a nonnegative signed 64-bit integer, excluding booleans."""
    return type(value) is int and 0 <= value <= MAX_SECURITY_EPOCH


def encode_b64url(data: bytes) -> str:
    """Encode unpadded URL-safe base64."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def decode_b64url(value: str, *, expected_bytes: int | None = None) -> bytes | None:
    """Accept only canonical unpadded URL-safe base64 of the requested size."""
    if not value or not BASE64URL_CHARS.issuperset(value):
        return None
    try:
        decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    except binascii.Error:
        return None
    if expected_bytes is not None and len(decoded) != expected_bytes:
        return None
    return decoded if encode_b64url(decoded) == value else None
