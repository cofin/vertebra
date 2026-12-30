"""Opaque URL-safe cursor pagination for agentic collections.

This module provides tamper-resistant cursor encoding and deterministic pagination
slicing across MCP tools, resources, prompts, skills, and A2A tasks.
"""

import base64
import binascii
import sys
from collections.abc import Sequence

import msgspec

from vertebra.agent.core.jsonrpc import INVALID_PARAMS, JSONRPCError, JSONRPCException

__all__ = [
    "CursorPage",
    "decode_b64url",
    "decode_cursor",
    "encode_b64url",
    "encode_cursor",
    "paginate_sequence",
]

MAX_CURSOR_LENGTH: int = 64


def encode_b64url(data: bytes) -> str:
    """Encode ``data`` using unpadded URL-safe Base64 ASCII."""
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def decode_b64url(value: str, *, validate: bool = True) -> bytes:
    """Decode a URL-safe Base64 string with optional stripped ``=`` padding."""
    padded = value + "=" * (-len(value) % 4)
    if validate:
        return base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
    return base64.urlsafe_b64decode(padded.encode("ascii"))


class CursorPage[T](msgspec.Struct, frozen=True, kw_only=True):
    """Immutable page of items bounded by an opaque cursor."""

    items: tuple[T, ...]
    """Items included in this page slice."""
    next_cursor: str | None = None
    """Opaque cursor pointing to the next page, or ``None`` on the final page."""
    total_count: int | None = None
    """Total number of items in the underlying sequence when known."""


def encode_cursor(offset: int) -> str:
    """Encode a non-negative integer item offset into a canonical URL-safe cursor string."""
    if isinstance(offset, bool) or offset < 0 or offset > sys.maxsize:
        msg = f"Offset must be an integer between 0 and {sys.maxsize}: {offset!r}"
        raise ValueError(msg)
    raw = f"offset:{offset}".encode("ascii")
    return encode_b64url(raw)


def decode_cursor(cursor: object) -> int:
    """Decode a canonical opaque cursor string into a non-negative integer offset.

    Enforces ``len(cursor) <= 64``, strict ASCII URL-safe Base64 without stray characters or
    padding, canonical ASCII decimal digits, ``0 <= offset <= sys.maxsize``, and exact
    round-trip equality with :func:`encode_cursor`.

    Raises:
        JSONRPCException: If the cursor is malformed, non-canonical, oversized,
            or contains an out-of-range offset.
    """
    if not isinstance(cursor, str) or not cursor or len(cursor) > MAX_CURSOR_LENGTH or not cursor.isascii():
        error = JSONRPCError(code=INVALID_PARAMS, message="Invalid cursor")
        raise JSONRPCException(error)

    if "=" in cursor:
        error = JSONRPCError(code=INVALID_PARAMS, message="Invalid cursor encoding")
        raise JSONRPCException(error)

    try:
        raw_bytes = decode_b64url(cursor, validate=True)
        raw = raw_bytes.decode("ascii")
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        error = JSONRPCError(code=INVALID_PARAMS, message="Invalid cursor encoding")
        raise JSONRPCException(error) from exc

    if not raw.startswith("offset:"):
        error = JSONRPCError(code=INVALID_PARAMS, message="Invalid cursor format")
        raise JSONRPCException(error)

    digits = raw[7:]
    if not digits or not digits.isascii() or not digits.isdigit():
        error = JSONRPCError(code=INVALID_PARAMS, message="Invalid cursor offset value")
        raise JSONRPCException(error)

    offset = int(digits)
    if offset < 0 or offset > sys.maxsize:
        error = JSONRPCError(code=INVALID_PARAMS, message="Invalid cursor offset range")
        raise JSONRPCException(error)

    if encode_cursor(offset) != cursor:
        error = JSONRPCError(code=INVALID_PARAMS, message="Non-canonical cursor encoding")
        raise JSONRPCException(error)

    return offset


def paginate_sequence[T](
    items: Sequence[T],
    cursor: str | None,
    page_size: int = 50,
) -> CursorPage[T]:
    """Slice an in-memory sequence into an opaque CursorPage.

    Args:
        items: The full sequence to paginate.
        cursor: The opaque pagination cursor from a previous page request.
        page_size: Maximum number of elements to include in this page.

    Returns:
        A CursorPage containing the current slice, next_cursor, and total_count.
    """
    if isinstance(page_size, bool) or page_size < 1:
        msg = f"Page size must be at least 1: {page_size!r}"
        raise ValueError(msg)

    offset = 0 if cursor is None else decode_cursor(cursor)
    total = len(items)

    if offset >= total:
        return CursorPage(items=(), next_cursor=None, total_count=total)

    end = min(offset + page_size, total)
    sliced = items[offset:end]
    next_cursor = encode_cursor(end) if end < total else None

    return CursorPage(items=tuple(sliced), next_cursor=next_cursor, total_count=total)
